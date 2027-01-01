//! Arguments for `curie cluster`: the Kubernetes tier.

use super::*;

/// Subcommands of `curie cluster hook`.
#[derive(Subcommand)]
pub(crate) enum ClusterHookAction {
    /// Run one cron hook now, bypassing its schedule, and print the run record.
    Fire {
        /// Agent name or id.
        agent: String,
        /// Trigger name on the in-force bundle.
        name: String,
        /// How long to wait for the turn to settle, in seconds.
        #[arg(long, default_value_t = 120)]
        wait_secs: u64,
        /// Print what would be requested and exit without making a request.
        #[arg(long)]
        dry_run: bool,
    },
    /// Read one durable hook run, including a run that is still in flight.
    Record {
        /// Agent name or id.
        agent: String,
        /// Trigger name on the in-force bundle.
        name: String,
        /// Hook run id.
        id: String,
        /// Print what would be requested and exit without making a request.
        #[arg(long)]
        dry_run: bool,
    },
    /// Read or rotate the targetless wake key for one named webhook.
    #[command(
        subcommand_precedence_over_arg = true,
        subcommand_negates_reqs = true,
        override_usage = "curie cluster hook wake-key [OPTIONS] <AGENT> <NAME>\n       curie cluster hook wake-key rotate [OPTIONS] <AGENT> <NAME>"
    )]
    WakeKey {
        #[command(subcommand)]
        command: Option<ClusterWakeKeyCommand>,
        /// Agent name or id.
        agent: Option<String>,
        /// Trigger name on the in-force bundle.
        name: Option<String>,
        /// Print the route and the word redacted, and exit without making a request.
        #[arg(long, global = true)]
        dry_run: bool,
    },
}

/// `cluster hook wake-key rotate`.
#[derive(Subcommand)]
pub(crate) enum ClusterWakeKeyCommand {
    /// Rotate the wake key. The new secret is not printed.
    Rotate {
        /// Agent name or id.
        agent: String,
        /// Trigger name on the in-force bundle.
        name: String,
    },
}

#[derive(Subcommand)]
pub(crate) enum ClusterConsoleAction {
    /// Mint a Console login code using the selected release credential.
    Login {
        /// Subject bound to the Console session created from this code.
        #[arg(long, value_name = "SUBJECT", value_parser = parse_console_subject)]
        subject: String,
        /// Platform API base URL. Omit to reach the release API over loopback.
        #[arg(long, env = "CURIE_API_URL")]
        api_url: Option<String>,
        /// Kubernetes namespace of the release. Default: curie.
        #[arg(long, default_value = "curie", env = "CURIE_NAMESPACE")]
        namespace: String,
        /// Helm release name. Default: curie.
        #[arg(long, default_value = "curie")]
        release: String,
        /// Print the request plan without minting a code.
        #[arg(long)]
        dry_run: bool,
    },
}

/// The connection and session flags every `cluster subscription` verb shares.
/// The caller's Console session cookie is the only credential: there is no
/// `--api-key`, and the release's platform key is never read.
#[derive(Args, Debug, Clone)]
pub(crate) struct SubscriptionSession {
    /// Private file (mode 0600 or stricter) holding only the value of your
    /// Console session cookie, __Host-curie_console_session.
    #[arg(long, value_name = "PATH")]
    pub(crate) session_file: PathBuf,
    /// Platform API base URL. Omit to reach the release API over loopback. A
    /// direct URL must use HTTPS unless it is loopback.
    #[arg(long, env = "CURIE_API_URL")]
    pub(crate) api_url: Option<String>,
    /// Kubernetes namespace of the release. Default: curie.
    #[arg(long, default_value = "curie", env = "CURIE_NAMESPACE")]
    pub(crate) namespace: String,
    /// Helm release name. Default: curie.
    #[arg(long, default_value = "curie")]
    pub(crate) release: String,
    /// Validate the files and print the request plan without making a request.
    #[arg(long)]
    pub(crate) dry_run: bool,
}

/// The flags of `<tier> factory-autonomy`, shared by both tiers.
///
/// Exactly one change per invocation: `--default`, `--override` or
/// `--enroll`, or none to read. The workflow and repository flags name the
/// workflow `--override` changes or `--enroll` enrolls, and are refused on
/// their own.
#[derive(Args, Debug, Clone)]
#[group(skip)]
pub(crate) struct FactoryAutonomyArgs {
    /// Factory agent id. A name is also accepted and resolved through the
    /// agent list.
    #[arg(long, value_name = "AGENT")]
    pub(crate) agent: String,
    /// Set the factory default level: off, supervised, guided, trusted,
    /// autonomous, or 0 to 4.
    #[arg(
        long = "default",
        value_name = "LEVEL",
        value_parser = commands::parse_autonomy_level,
        groups = ["factory_autonomy_change", "factory_autonomy_versioned"]
    )]
    pub(crate) default_level: Option<u8>,
    /// Set one enrolled workflow's override: inherit (follow the factory
    /// default), off, supervised, guided, trusted, autonomous, or 0 to 4.
    /// Needs --workflow-id and the repository identity flags.
    #[arg(
        long = "override",
        value_name = "LEVEL",
        value_parser = commands::parse_autonomy_override,
        groups = [
            "factory_autonomy_change",
            "factory_autonomy_versioned",
            "factory_autonomy_workflow",
        ],
        requires_all = ["workflow_id", "repository_kind", "repository_host", "repository_id"]
    )]
    pub(crate) override_level: Option<commands::AutonomyOverride>,
    /// Enroll the factory's one pilot CI workflow; it starts at the pilot
    /// override. Needs --workflow-id, the repository identity flags and
    /// --repository-path.
    #[arg(
        long,
        groups = ["factory_autonomy_change", "factory_autonomy_workflow"],
        requires_all = [
            "workflow_id",
            "repository_kind",
            "repository_host",
            "repository_id",
            "repository_path",
        ]
    )]
    pub(crate) enroll: bool,
    /// The CI workflow's numeric id.
    #[arg(
        long,
        value_name = "N",
        value_parser = clap::value_parser!(i64).range(1..=9_007_199_254_740_991),
        requires = "factory_autonomy_workflow"
    )]
    pub(crate) workflow_id: Option<i64>,
    /// Repository forge kind, as the forges config names it (e.g. github).
    #[arg(long, value_name = "KIND", requires = "factory_autonomy_workflow")]
    pub(crate) repository_kind: Option<String>,
    /// Repository forge host (e.g. github.com).
    #[arg(long, value_name = "HOST", requires = "factory_autonomy_workflow")]
    pub(crate) repository_host: Option<String>,
    /// Repository project id on the forge: its immutable identity.
    #[arg(
        long,
        value_name = "PROJECT_ID",
        requires = "factory_autonomy_workflow"
    )]
    pub(crate) repository_id: Option<String>,
    /// Repository path for display, OWNER/NAME (--enroll only; never identity).
    #[arg(long, value_name = "OWNER/NAME", requires = "enroll")]
    pub(crate) repository_path: Option<String>,
    /// The policy version this change is based on. Omit to read the policy
    /// first and send the version read; the API refuses either when the
    /// policy has moved since.
    #[arg(
        long,
        value_name = "N",
        value_parser = clap::value_parser!(i64).range(0..=2_147_483_647),
        requires = "factory_autonomy_versioned"
    )]
    pub(crate) expected_version: Option<i64>,
}

impl FactoryAutonomyArgs {
    /// Split into the agent and the change flags the handler resolves.
    pub(crate) fn into_parts(self) -> (String, commands::FactoryAutonomyFlags) {
        (
            self.agent,
            commands::FactoryAutonomyFlags {
                default_level: self.default_level,
                override_level: self.override_level,
                enroll: self.enroll,
                workflow_id: self.workflow_id,
                repository_kind: self.repository_kind,
                repository_host: self.repository_host,
                repository_id: self.repository_id,
                repository_path: self.repository_path,
                expected_version: self.expected_version,
            },
        )
    }
}

/// The learned rule flags of `cluster memory`. `--rules` lists; `--accept`,
/// `--reject` and `--remove` act as the signed-in person, so they read a
/// private session file and never the platform key.
#[derive(Args, Debug, Default, Clone)]
#[group(skip)]
#[command(group(clap::ArgGroup::new("rule_surface").multiple(true)))]
pub(crate) struct MemoryRuleArgs {
    /// List learned rules (`GET /agents/{id}/memory/rules`).
    #[arg(
        long,
        conflicts_with_all = [
            "add", "delete", "guidance", "guidance_from", "reset_guidance",
        ],
        group = "rule_surface"
    )]
    pub(crate) rules: bool,
    /// With --rules, show only rules in this state: proposed, accepted,
    /// rejected or removed.
    #[arg(long, value_name = "STATE", requires = "rules")]
    pub(crate) rule_state: Option<String>,
    /// With --rules, show only rules of this exact scope key.
    #[arg(
        long,
        value_name = "KEY",
        requires = "rules",
        conflicts_with = "channel"
    )]
    pub(crate) scope_key: Option<String>,
    /// With --rules, show only the agent scope rules (not a channel's or a
    /// repository's). `--channel KIND=ADDRESS` with --rules selects one
    /// bound channel instead.
    #[arg(
        long,
        requires = "rule_surface",
        conflicts_with_all = ["channel", "scope_key"]
    )]
    pub(crate) agent_scope: bool,
    /// Accept this proposed rule. With --channel KIND=ADDRESS or --agent-scope
    /// the rule must be in that scope or nothing is sent. Needs --expected-version and --session-file.
    #[arg(
        long,
        value_name = "RULE_ID",
        groups = ["rule_action", "rule_verb", "rule_surface"],
        requires_all = ["expected_version", "session_file"],
        conflicts_with_all = [
            "add", "delete", "guidance", "guidance_from", "reset_guidance",
            "reject", "remove",
        ]
    )]
    pub(crate) accept: Option<String>,
    /// Reject this proposed rule. Needs --expected-version and --session-file.
    #[arg(
        long,
        value_name = "RULE_ID",
        groups = ["rule_action", "rule_verb", "rule_surface"],
        requires_all = ["expected_version", "session_file"],
        conflicts_with_all = [
            "add", "delete", "guidance", "guidance_from", "reset_guidance",
            "accept", "remove",
        ]
    )]
    pub(crate) reject: Option<String>,
    /// Remove this accepted rule. Needs --expected-version and --session-file.
    #[arg(
        long,
        value_name = "RULE_ID",
        groups = ["rule_action", "rule_verb", "rule_surface"],
        requires_all = ["expected_version", "session_file"],
        conflicts_with_all = [
            "add", "delete", "guidance", "guidance_from", "reset_guidance",
            "accept", "reject",
        ]
    )]
    pub(crate) remove: Option<String>,
    /// Version of the rule to change, as `--rules` reports it.
    #[arg(
        long,
        value_name = "N",
        value_parser = clap::value_parser!(i64).range(1..),
        requires = "rule_action"
    )]
    pub(crate) expected_version: Option<i64>,
    /// Private file (mode 0600 or stricter) holding only the value of your
    /// Console session cookie, __Host-curie_console_session. Used by --accept,
    /// --reject and --remove, which never send the platform key. With --rules
    /// it lists with the session instead of the platform key.
    #[arg(long, value_name = "PATH", requires = "rule_surface")]
    pub(crate) session_file: Option<PathBuf>,
}

impl MemoryRuleArgs {
    /// The one rule change asked for, with the rule id.
    pub(crate) fn action(&self) -> Option<(commands::MemoryRuleVerb, String)> {
        use commands::MemoryRuleVerb as Verb;
        [
            (Verb::Accept, &self.accept),
            (Verb::Reject, &self.reject),
            (Verb::Remove, &self.remove),
        ]
        .into_iter()
        .find_map(|(verb, id)| id.clone().map(|id| (verb, id)))
    }
}

/// The grant file an enroll, replace or reconnect sends.
#[derive(Args, Debug, Clone)]
pub(crate) struct SubscriptionTokenFile {
    /// Private file (mode 0600 or stricter) holding only the token printed by
    /// `claude setup-token`. One trailing newline is ignored.
    #[arg(long, value_name = "PATH")]
    pub(crate) token_file: PathBuf,
}

/// The compare-and-set version a replace, reconnect or disconnect writes at.
#[derive(Args, Debug, Clone)]
pub(crate) struct SubscriptionExpectedVersion {
    /// Enrollment version to change, as `status` reports it. Omit to read the
    /// current version first.
    #[arg(long, value_name = "N", value_parser = clap::value_parser!(i64).range(1..))]
    pub(crate) expected_version: Option<i64>,
}

/// Subcommands of `curie cluster subscription`.
#[derive(Subcommand, Debug, Clone)]
pub(crate) enum ClusterSubscriptionAction {
    /// Show your personal Claude enrollment: state, generation, version and
    /// pending teardown.
    Status {
        #[command(flatten)]
        session: SubscriptionSession,
    },
    /// Enroll a personal Claude grant for the first time (generation 1).
    Enroll {
        #[command(flatten)]
        session: SubscriptionSession,
        #[command(flatten)]
        token: SubscriptionTokenFile,
    },
    /// Replace the active grant. Runtimes using the old grant are stopped.
    Replace {
        #[command(flatten)]
        session: SubscriptionSession,
        #[command(flatten)]
        token: SubscriptionTokenFile,
        #[command(flatten)]
        expected: SubscriptionExpectedVersion,
    },
    /// Reconnect a disconnected enrollment with a new grant.
    Reconnect {
        #[command(flatten)]
        session: SubscriptionSession,
        #[command(flatten)]
        token: SubscriptionTokenFile,
        #[command(flatten)]
        expected: SubscriptionExpectedVersion,
    },
    /// Disconnect the active grant and stop its runtimes. This does not revoke
    /// the grant at the provider.
    Disconnect {
        #[command(flatten)]
        session: SubscriptionSession,
        #[command(flatten)]
        expected: SubscriptionExpectedVersion,
    },
}

impl ClusterSubscriptionAction {
    pub(crate) fn session(&self) -> &SubscriptionSession {
        match self {
            Self::Status { session }
            | Self::Enroll { session, .. }
            | Self::Replace { session, .. }
            | Self::Reconnect { session, .. }
            | Self::Disconnect { session, .. } => session,
        }
    }

    pub(crate) fn session_mut(&mut self) -> &mut SubscriptionSession {
        match self {
            Self::Status { session }
            | Self::Enroll { session, .. }
            | Self::Replace { session, .. }
            | Self::Reconnect { session, .. }
            | Self::Disconnect { session, .. } => session,
        }
    }
}

#[derive(Subcommand)]
pub(crate) enum ClusterAction {
    /// Bootstrap access to the Curie Console.
    Console {
        #[command(subcommand)]
        action: ClusterConsoleAction,
    },
    /// Enroll, replace, reconnect or disconnect your own personal Claude grant,
    /// authenticated by your Console session. The token is read from a private
    /// file and is never printed.
    Subscription {
        #[command(subcommand)]
        action: ClusterSubscriptionAction,
    },
    /// Manage your own coding instructions using a Console principal session.
    /// The content reaches the model provider and must not contain credentials.
    /// The response reports whether this deployment applies them to factory runs.
    CodingInstructions {
        #[command(subcommand)]
        action: ClusterCodingInstructionsAction,
    },
    /// Report value paths that differ between a release and pending Helm files.
    /// A nonempty report is advisory and exits successfully.
    LintValues {
        /// Pending Helm values files in application order.
        #[arg(short = 'f', long = "values", required = true, value_name = "FILE")]
        files: Vec<PathBuf>,
        /// Kubernetes namespace.
        #[arg(long, default_value = "curie", env = "CURIE_NAMESPACE")]
        namespace: String,
        /// Helm release name.
        #[arg(long, default_value = "curie")]
        release: String,
    },
    /// Install or upgrade the Curie release via Helm (helm upgrade --install).
    /// By default it puts the UI and Langfuse on node ports for tailnet/LAN
    /// access; pass --no-expose to keep them ClusterIP-only. Set
    /// CURIE_CREDENTIALS to a supported model provider credential
    /// (CURIE_MODEL_CREDENTIALS is a deprecated alias) to install with the real
    /// model. A fresh install without it uses fake mode. A rerun preserves the
    /// recorded model configuration. Use --fake-model to explicitly downgrade
    /// to fake mode. An sk-ant- or sk-or- credential infers its provider egress
    /// when --allow-egress-host is absent. Other credential shapes remain sealed
    /// until their provider or a raw range is explicit. A controller owned by
    /// another Helm release is reused. A healthy unowned controller whose image
    /// matches the chart is reused. An unhealthy or different unowned controller
    /// stops the install and names the kubectl repair. A direct GET that
    /// returns NotFound applies security.gvisor.mode=off before the first
    /// install and prints the inference. A forbidden lookup still applies that
    /// override from the exact admission result and retries once. Every
    /// inferred value is printed.
    Up {
        /// Ordered Helm values files (repeatable); explicit flags take precedence.
        // @spec CLUSTER-VALUES-FILES c1-c4
        #[arg(short = 'f', long = "values-file", value_name = "FILE")]
        values_files: Vec<PathBuf>,
        /// Kubernetes namespace.
        #[arg(long, default_value = "curie", env = "CURIE_NAMESPACE")]
        namespace: String,
        /// Helm release name.
        #[arg(long, default_value = "curie")]
        release: String,
        /// Helm chart. Default: the version-pinned chart release asset on release builds; local `charts/curie` on dev builds. Pass a path or ref to override.
        #[arg(long)]
        chart: Option<String>,
        /// Keep the UI and Langfuse services ClusterIP instead of NodePort.
        #[arg(long)]
        no_expose: bool,
        /// Skip deploying the observability stack (Langfuse, ClickHouse, and
        /// the OpenTelemetry Collector) for a lighter cluster footprint.
        #[arg(long)]
        no_observability: bool,
        /// Adopt a pre-existing namespace that already has its own labels or
        /// objects. Without this, such a namespace is refused. The adoption is
        /// recorded on the namespace (curietech.ai/adopted-by, adopted-in, and
        /// the adopted-at/adopted-labels/adopted-contents annotations), and an
        /// adopted namespace is RETAINED by cluster down rather than deleted,
        /// so your pre-existing objects are never swept. It never adopts the
        /// shared agent-sandbox-system namespace or a terminating one, and it
        /// never admits a namespace whose contents cannot be read.
        #[arg(long)]
        adopt: bool,
        /// Force the sealed fake-model install even when CURIE_CREDENTIALS
        /// is set (dev/CI escape hatch); suppresses the fake-model warning.
        #[arg(long)]
        fake_model: bool,
        /// Model id, forwarded as CURIE_MODEL. Omit for the SDK default.
        /// Setting it makes token usage attributable in Langfuse traces.
        #[arg(long, conflicts_with = "local_model")]
        model: Option<String>,
        /// Run the named model through the chart inference deployment.
        #[arg(
            long,
            num_args = 0..=1,
            default_missing_value = commands::DEFAULT_LOCAL_MODEL,
            value_parser = parse_model_ref,
            conflicts_with = "fake_model"
        )]
        local_model: Option<String>,
        /// Explicitly open runner egress to a named model provider's API host(s),
        /// resolved to narrow host routes at install time (repeatable). An sk-ant-
        /// or sk-or- credential infers anthropic or openrouter when this flag is
        /// absent. An explicit list that omits the detected provider is an error.
        /// One of: anthropic,
        /// openrouter, zhipu, moonshot, deepseek. Provider native Zhipu,
        /// Moonshot, and DeepSeek also need their matching worker runtime base
        /// URL; a credential plus egress alone does not reach them. For a raw
        /// CIDR, use --allow-web-egress.
        #[arg(long = "allow-egress-host", value_name = "PROVIDER")]
        allow_egress_host: Vec<String>,
        /// Open runner egress to a declared destination for skill web access,
        /// repeatable CIDR, TCP 443. Additive to provider egress. Omit to keep
        /// general web egress sealed.
        #[arg(long = "allow-web-egress", value_name = "CIDR")]
        allow_web_egress: Vec<String>,
        /// GitHub credential the API uses for the git-flow bundle clone and the
        /// eval commit status, needed for private repositories. Passed to helm
        /// through a private 0600 values file, not as an argument, so it stays
        /// out of the helm command line and the printed plan. Supply it through
        /// CURIE_GITHUB_TOKEN to also keep it out of your shell history and the
        /// process table: a value typed after this flag is in curie's own argv.
        /// Omit it and a later cluster up preserves whatever was recorded.
        #[arg(
            long = "github-token",
            value_name = "TOKEN",
            env = "CURIE_GITHUB_TOKEN",
            hide_env_values = true,
            conflicts_with = "clear_github_token"
        )]
        github_token: Option<String>,
        /// Remove the recorded GitHub credential from the release. An empty
        /// --github-token does NOT clear it; this flag is the only way, so an
        /// empty environment variable cannot destroy a working credential.
        #[arg(long = "clear-github-token")]
        clear_github_token: bool,
        /// Extra `--set KEY=VAL` passed through to helm verbatim (repeatable).
        #[arg(long = "set", value_name = "KEY=VAL")]
        set: Vec<String>,
        /// Install with the chart's built-in dev-default secrets instead of
        /// generating strong per-release randoms. Deterministic, for local dev
        /// and CI only -- these defaults are published in the public repo.
        /// Applies to a fresh install or a release already on dev defaults; it
        /// is refused against a release installed without it, since switching
        /// an existing release onto the published defaults breaks
        /// authentication against the credentials its PVCs still hold.
        #[arg(long)]
        dev: bool,
        /// Print the helm command that would run and exit without executing.
        #[arg(long)]
        dry_run: bool,
        /// Apply contract or irreversible schema migrations. Without this flag
        /// the upgrade Job refuses those migrations before mutation so a patch
        /// rollback window stays intact (#2300).
        #[arg(long = "forward-only")]
        forward_only: bool,
        /// Install the end to end connector's identity on this release's
        /// cluster (ADR 0176 decision 4). Pass it only on the owner release of
        /// a separate TEST cluster. It renders a service account that may
        /// create and delete only namespaces carrying the connector's prefix
        /// and ownership label, may act only inside them, and holds no cluster
        /// scoped write; a ValidatingAdmissionPolicy enforces the prefix and
        /// label at the API server (Kubernetes 1.30 or newer). A later
        /// `cluster up` without this flag removes the identity.
        #[arg(long = "e2e-connector-identity")]
        e2e_connector_identity: bool,
    },
    /// Uninstall the release and sweep its runtime namespaces, running helm
    /// uninstall followed by kubectl delete namespace. The namespace delete
    /// is scoped to namespaces this release created, matched by both its
    /// release name and install namespace, so another release's namespaces
    /// on the same cluster are never touched. Pre-existing namespaces and
    /// the agents.x-k8s.io CRDs are left in place. The sweep waits at most
    /// 300s, plus up to 300s more while only namespace-controller objects
    /// (events, endpoints, endpoint slices, kube-root-ca.crt) remain. If
    /// owned namespaces remain, the command exits 3 and does not remove
    /// finalizers.
    Down {
        /// Kubernetes namespace.
        #[arg(long, default_value = "curie", env = "CURIE_NAMESPACE")]
        namespace: String,
        /// Helm release name.
        #[arg(long, default_value = "curie")]
        release: String,
        /// Skip the interactive confirmation prompt.
        #[arg(long)]
        yes: bool,
        /// Print the commands that would run and exit without executing.
        #[arg(long)]
        dry_run: bool,
    },
    /// Roll the release back to the newest revision that is actually known good.
    ///
    /// A bare `helm rollback` targets the immediately preceding revision. On a
    /// cluster with no `runsc` RuntimeClass that is the wrong one: `cluster up`
    /// records a FAILED revision before its successful gVisor-off retry, so the
    /// history alternates failed/superseded and the preceding revision is a
    /// failed one, a manifest Helm never finished applying.
    ///
    /// When the newest revision is above the newest `deployed` serving revision
    /// with a status other than `deployed` or `superseded`, this verb rolls back
    /// to that serving revision. Otherwise it selects the newest prior `deployed`
    /// or `superseded` revision, printing which ineligible revisions it passed
    /// over. See issues #1899 and #4335.
    /// A dry run reads Helm history and prints the resolved target without
    /// probing the live schema or running the rollback.
    Rollback {
        /// Roll back to this exact revision instead of the newest safe one. A
        /// revision that is not `deployed` or `superseded` is refused unless
        /// --allow-failed-revision is also passed.
        #[arg(long)]
        revision: Option<u32>,
        /// Permit --revision to name a revision helm never finished applying
        /// (`failed`, `pending-*`, `uninstalling`). Off by default. Requires
        /// --revision -- auto-select never chooses an ineligible revision, so
        /// this flag alone would otherwise be a silent no-op.
        #[arg(long, requires = "revision")]
        allow_failed_revision: bool,
        /// Assert the live Alembic revision instead of reading it from the API
        /// pod. The schema-window check still runs against this value. Use when
        /// every API replica is unexecutable (CrashLoopBackOff, Init,
        /// ImagePullBackOff).
        #[arg(long, value_name = "REV")]
        live_schema_revision: Option<String>,
        /// Kubernetes namespace.
        #[arg(long, default_value = "curie", env = "CURIE_NAMESPACE")]
        namespace: String,
        /// Helm release name.
        #[arg(long, default_value = "curie")]
        release: String,
        /// Skip the interactive confirmation prompt.
        #[arg(long)]
        yes: bool,
        /// Read Helm history and print the selected revision and commands without
        /// probing the live schema or running the rollback.
        #[arg(long)]
        dry_run: bool,
    },
    /// Run the resumable cluster upgrade lifecycle to a target version.
    ///
    /// Plans, validates, checks the worker workload is reachable, checkpoints,
    /// migrates, applies, proves exact convergence, runs a target-version
    /// canary, and records the new known-good revision. The worker drain gate
    /// itself is the chart's own pre-upgrade Helm hook, which runs during
    /// apply and is observed at the convergence step. The operator does not
    /// pass Helm merge flags. A failed attempt either leaves the previous
    /// known-good version serving or returns one fail-forward command. See
    /// issue #2301.
    Upgrade {
        /// Ordered Helm values files (repeatable); explicit flags take precedence.
        // @spec CLUSTER-VALUES-FILES c1-c4
        #[arg(short = 'f', long = "values-file", value_name = "FILE")]
        values_files: Vec<PathBuf>,
        /// Target Curie version (chart/app version) to upgrade to.
        #[arg(long = "to", value_name = "VERSION")]
        to: String,
        /// Kubernetes namespace.
        #[arg(long, default_value = "curie", env = "CURIE_NAMESPACE")]
        namespace: String,
        /// Helm release name.
        #[arg(long, default_value = "curie")]
        release: String,
        /// Helm chart. An explicit path or ref overrides the default. Default:
        /// the version-pinned release asset for `--to` on release builds; local
        /// `charts/curie` on dev builds.
        #[arg(long)]
        chart: Option<String>,
        /// Skip the interactive confirmation prompt.
        #[arg(long)]
        yes: bool,
        /// Print the redacted upgrade plan and exit without mutating.
        #[arg(long)]
        dry_run: bool,
        /// Apply contract or irreversible schema migrations. Without this flag
        /// the upgrade Job refuses those migrations before mutation so a patch
        /// rollback window stays intact (#2300).
        #[arg(long = "forward-only")]
        forward_only: bool,
        /// Proceed when a stock dark factory runner layer cannot be rebound for
        /// --to: clear its binding so the agent runs the platform runner without
        /// its layer until it is rebound. Refused by default.
        #[arg(long)]
        allow_stock_layer_clear: bool,
        /// Take over this exact holder after verifying its CLI and Helm action
        /// have stopped. Refuses while a release hook Job is running; recovers
        /// an orphaned pending upgrade by rolling back to the serving revision.
        #[arg(long, value_name = "HOLDER")]
        take_over: Option<String>,
    },
    /// Carry bundle objects across a chart upgrade that renames the object
    /// store (issue #1324).
    ///
    /// Chart 0.6.0 renamed the in-cluster store from `minio` to `rustfs`. Helm
    /// does a full upgrade, so the old StatefulSet -- and the bundles in it --
    /// are deleted. Every sandbox downloads its bundle from that store at
    /// start, so an empty one stops the bot answering rather than merely
    /// breaking rollbacks.
    ///
    /// One command does the whole thing:
    ///
    ///   curie cluster migrate-store
    ///
    /// It stages every object into a pod Helm does not own, upgrades the
    /// release, loads them into the new store, and verifies per object -- a
    /// concurrent push can legitimately add one mid-migration, and only a
    /// per-object diff tells that from data loss.
    ///
    /// Running it as one operation is the safe default because the halfway
    /// state is an empty store, which stops the bot answering. It also means no
    /// `--allow-stateful-removal`: that override exists so a human confirms the
    /// data is safe, and here the command staged it itself moments earlier.
    ///
    /// `--phase export` / `--phase import` run a single half, for recovery when
    /// an upgrade already happened or a run was interrupted.
    MigrateStore {
        /// Run only one half. Omit for the whole migration -- export, upgrade,
        /// import and verify -- which is the safe default: the halfway state is
        /// an empty store, and that stops the bot answering. The split phases
        /// exist for recovery, when an upgrade already happened or a run was
        /// interrupted.
        #[arg(long, value_parser = ["export", "import"])]
        phase: Option<String>,
        /// Kubernetes namespace.
        #[arg(long, default_value = "curie", env = "CURIE_NAMESPACE")]
        namespace: String,
        /// Helm release name.
        #[arg(long, default_value = "curie")]
        release: String,
        /// Chart reference, used by `export` to see which store the upgrade
        /// would render.
        #[arg(long)]
        chart: Option<String>,
        /// Bundle bucket name, matching the platform's BUNDLE_BUCKET.
        #[arg(long, default_value = "curie-bundles")]
        bucket: String,
        /// Keep the staging pod after a successful import, instead of deleting
        /// it. The staged copy is the only thing standing between a failed
        /// import and an empty store, so keep it until you have verified a turn.
        #[arg(long)]
        keep_staging: bool,
        /// Print the commands that would run and exit without executing.
        #[arg(long)]
        dry_run: bool,
    },
    /// Report release health and access URLs (read-only: helm status + kubectl).
    Status {
        /// Kubernetes namespace.
        #[arg(long, default_value = "curie", env = "CURIE_NAMESPACE")]
        namespace: String,
        /// Helm release name.
        #[arg(long, default_value = "curie")]
        release: String,
        /// Print the read-only commands that would run and exit.
        #[arg(long)]
        dry_run: bool,
    },
    /// Open loopback port-forwards to the Console and Langfuse of a release
    /// whose services are ClusterIP (`cluster up --no-expose`, and what
    /// `factory quickstart` installs). Runs in the foreground; the
    /// forwards exist only while it runs. Press Ctrl-C to stop them.
    Access {
        /// Kubernetes namespace.
        #[arg(long, default_value = "curie", env = "CURIE_NAMESPACE")]
        namespace: String,
        /// Helm release name.
        #[arg(long, default_value = "curie")]
        release: String,
        /// Local port for the Console. Default: derived from the service port
        /// the way `cluster status` names it (18080 for the default UI port).
        #[arg(long, value_name = "PORT", value_parser = clap::value_parser!(u16).range(1..))]
        ui_port: Option<u16>,
        /// Local port for Langfuse. Default: 23000, the port the chart's
        /// Langfuse sign-in URL (`langfuse.nextauthUrl`) names.
        #[arg(long, value_name = "PORT", value_parser = clap::value_parser!(u16).range(1..))]
        langfuse_port: Option<u16>,
        /// Print the commands that would run and exit without executing.
        #[arg(long)]
        dry_run: bool,
    },
    /// Show the release's observability surfaces (Curie Console + Langfuse traces/cost + API base).
    Observability {
        /// Query platform observability data through the Curie API. Omit to
        /// preserve the existing URL/surface report.
        #[command(subcommand)]
        query: Option<ClusterObservabilityQuery>,
        /// Kubernetes namespace.
        #[arg(long, global = true, default_value = "curie", env = "CURIE_NAMESPACE")]
        namespace: String,
        /// Helm release name.
        #[arg(long, global = true, default_value = "curie")]
        release: String,
        /// Print the read-only discovery commands that would run and exit.
        #[arg(long)]
        dry_run: bool,
        /// Also open the browsable surfaces in a browser. Off by default: the URLs
        /// are printed and nothing is opened unless --open is passed, and --json
        /// never opens a browser.
        #[arg(long)]
        open: bool,
    },
    /// Connect or disconnect the cluster release from a real Slack workspace. Exactly one Curie release may connect to a given Slack app.
    Comms {
        /// Chat surface to configure. Required until the CLI grows more than
        /// one comms target.
        #[arg(long)]
        slack: bool,
        /// Clear the Slack tokens from the release instead of setting them.
        #[arg(long)]
        disconnect: bool,
        /// Slack app token. Defaults from SLACK_APP_TOKEN.
        #[arg(
            long,
            env = "SLACK_APP_TOKEN",
            hide_env_values = true,
            default_value = ""
        )]
        app_token: String,
        /// Slack bot token. Defaults from SLACK_BOT_TOKEN.
        #[arg(
            long,
            env = "SLACK_BOT_TOKEN",
            hide_env_values = true,
            default_value = ""
        )]
        bot_token: String,
        /// Kubernetes namespace.
        #[arg(long, default_value = "curie", env = "CURIE_NAMESPACE")]
        namespace: String,
        /// Helm release name.
        #[arg(long, default_value = "curie")]
        release: String,
        /// Helm chart. Default: the version-pinned chart release asset on release builds; local `charts/curie` on dev builds. Pass a path or ref to override.
        #[arg(long)]
        chart: Option<String>,
        /// Print the helm command that would run and exit without executing.
        #[arg(long)]
        dry_run: bool,
    },
    /// Give the platform its own GitHub identity so agent repos need no deploy workflow (ADR-0092).
    GithubApp {
        /// The App's numeric id, from its GitHub settings page.
        #[arg(long, default_value = "")]
        app_id: String,
        /// Path to the App's PEM private key file. The path is passed to helm
        /// with --set-file, so the key's contents never enter argv.
        #[arg(long, default_value = "")]
        private_key: String,
        /// Name of a Secret you manage that holds the App's PEM. The chart only
        /// references it, so the key never enters helm release history. The
        /// recommended path; mutually exclusive with --private-key.
        #[arg(long, default_value = "")]
        existing_secret: String,
        /// Data key inside --existing-secret holding the PEM.
        #[arg(long, default_value = crate_github_app::DEFAULT_APP_KEY_DATA_KEY)]
        existing_secret_key: String,
        /// Where the platform clones from. Change only for GitHub Enterprise.
        #[arg(long, default_value = crate_github_app::DEFAULT_CLONE_BASE)]
        clone_base: String,
        /// Clear the App credentials, falling back to api.githubToken.
        #[arg(long)]
        disconnect: bool,
        /// Kubernetes namespace.
        #[arg(long, default_value = "curie", env = "CURIE_NAMESPACE")]
        namespace: String,
        /// Helm release name.
        #[arg(long, default_value = "curie")]
        release: String,
        /// Helm chart. Default: the version-pinned chart release asset on release builds; local `charts/curie` on dev builds. Pass a path or ref to override.
        #[arg(long)]
        chart: Option<String>,
        /// Print the helm command that would run and exit without executing.
        #[arg(long)]
        dry_run: bool,
    },
    /// Configure GitHub factory intake or update already bound repository
    /// runners and Docker access on an existing release.
    Factory {
        /// Select polling or webhook intake. Omit to keep the recorded mode.
        #[arg(long, value_parser = ["poll", "webhook"])]
        intake: Option<String>,
        /// Select the installation's model auth mode (factory.modelAuthMode):
        /// service or personal. Personal needs the Kubernetes sandbox
        /// substrate. Given alone, it writes only the mode and leaves intake
        /// as recorded. Omit to keep the recorded mode.
        #[arg(long, value_parser = ["service", "personal"], conflicts_with_all = ["disable", "repo_runners", "repo_docker"])]
        model_auth_mode: Option<String>,
        /// Allow this GitHub repository (`owner/repo` or `owner/*`). Repeatable.
        /// Sets `api.githubRepoAllowlist`. With --app-id, pass at least one
        /// --repo or use --all-installed-repos to allow the whole installation.
        /// With --repo-runner/--repo-docker, selects advisory discovery only;
        /// the recorded intake allowlist stays unchanged.
        #[arg(long = "repo", value_name = "OWNER/REPO")]
        repos: Vec<String>,
        /// Allow every repository the GitHub App is installed on. Requires
        /// --app-id and cannot be combined with --repo.
        #[arg(long, conflicts_with = "repos", requires = "app_id")]
        all_installed_repos: bool,
        /// Issue label that hands an issue to the factory. Required (here or
        /// already recorded on the release); no whitespace, 50 chars max.
        #[arg(long)]
        label: Option<String>,
        /// GitHub App login (the app slug, no '@', e.g. `my-app-slug`) whose
        /// comment mention hands an issue to the factory. Required (here or
        /// already recorded on the release).
        #[arg(long)]
        mention: Option<String>,
        /// Public base URL the factory links its progress cards to.
        #[arg(long, value_name = "URL")]
        card_base_url: Option<String>,
        /// File holding the GitHub webhook secret. Alternatively set
        /// CURIE_GITHUB_WEBHOOK_SECRET; never both. The secret never enters argv.
        #[arg(long, value_name = "PATH")]
        webhook_secret_file: Option<PathBuf>,
        /// Give this agent's sandboxes egress to the configured code hosts and
        /// trackers (factory.sandboxEgress.<AGENT>). Repeatable.
        #[arg(long = "forge-egress", value_name = "AGENT")]
        forge_egress: Vec<String>,
        /// Turn the factory intake off; changes nothing else.
        #[arg(long)]
        disable: bool,
        /// The factory GitHub App's numeric App ID. Pair with
        /// --private-key-file. Without both, and with no App recorded on the
        /// release, the command prints the App registration link and applies
        /// nothing. Mention and label default from the App. Choose the
        /// allowlist with --repo (repeatable) or --all-installed-repos.
        /// Repository updates accept this only for optional advisory discovery.
        #[arg(long, value_name = "ID", requires = "private_key_file")]
        app_id: Option<String>,
        /// File holding the App's PEM private key. Stored in a Kubernetes
        /// Secret through kubectl stdin; the key never enters argv.
        /// Repository updates use it for discovery and do not store it.
        #[arg(long, value_name = "PATH", requires = "app_id")]
        private_key_file: Option<PathBuf>,
        /// Print the registration link for this GitHub organization instead
        /// of your personal account.
        #[arg(long, value_name = "ORG")]
        org: Option<String>,
        /// Helm `--timeout` in seconds for the upgrade. Default: the release's
        /// own drain contract, the `curie.ai/minimum-helm-timeout-seconds`
        /// annotation on its pre-upgrade worker drain hook (worker
        /// deliveryBudgetSeconds + reserve + Job and grace slack), never below
        /// 900. A factory install with a 10800s budget needs about 21900s.
        #[arg(long, value_name = "SECONDS", value_parser = clap::value_parser!(u64).range(1..))]
        timeout: Option<u64>,
        /// Bind this digest-pinned runner image in the same helm upgrade as
        /// the intake settings (`AGENT=ghcr.io/example/runner@sha256:<digest>`).
        /// The chart is still `--chart`. The values mode stays `--reuse-values`.
        #[arg(long, value_name = "AGENT=IMAGE")]
        runner_image: Option<String>,
        /// Build and replace an already bound repository's runner from SPEC.
        /// Repeatable; repository updates preserve the intake allowlist.
        #[arg(long = "repo-runner", value_name = "OWNER/REPO=SPEC", requires = "registry", conflicts_with_all = ["disable", "intake", "label", "mention", "card_base_url", "webhook_secret_file", "forge_egress", "org", "runner_image"])]
        repo_runners: Vec<String>,
        /// Registry for repository runner builds, such as ghcr.io/acme-corp.
        #[arg(long, value_name = "REGISTRY", requires = "repo_runners")]
        registry: Option<String>,
        /// Enable Docker for an already bound repository. Repeatable; requires
        /// the catalog docker-cli in its replacement or recorded runner.
        #[arg(long = "repo-docker", value_name = "OWNER/REPO", conflicts_with_all = ["disable", "intake", "label", "mention", "card_base_url", "webhook_secret_file", "forge_egress", "org", "runner_image"])]
        repo_docker: Vec<String>,
        /// Kubernetes namespace.
        #[arg(long, default_value = "curie", env = "CURIE_NAMESPACE")]
        namespace: String,
        /// Helm release name.
        #[arg(long, default_value = "curie")]
        release: String,
        /// Helm chart. Default: the version-pinned chart release asset on release builds; local `charts/curie` on dev builds. Pass a path or ref to override.
        #[arg(long)]
        chart: Option<String>,
        /// Print the commands that would run and exit without executing.
        #[arg(long)]
        dry_run: bool,
    },
    /// Drive the deployed Kubernetes release end to end with zero Slack contact.
    Message {
        /// The user message text.
        text: String,
        /// Slack channel id to send as; must match one of the target agent's
        /// channels. Omit when exactly one channel is bound across all
        /// deployed agents (errors on zero or several).
        #[arg(long)]
        channel: Option<String>,
        /// Send as this agent's Slack binding (ADR-0168 decision 8): the channel
        /// and the identity come from the binding. Pair with --channel when the
        /// agent answers on several.
        #[arg(long, value_name = "NAME")]
        agent: Option<String>,
        /// Existing thread ts to continue a conversation; omit to start a new
        /// thread. Pair with --channel to keep multi-turn context.
        #[arg(long)]
        thread: Option<String>,
        /// Reuse the last turn's context (channel, thread, transport) recorded
        /// in .curie/last-turn.json in the working directory; type only the
        /// new message text.
        #[arg(long = "continue")]
        r#continue: bool,
        /// Kubernetes namespace of the release. Default: curie.
        #[arg(long, env = "CURIE_NAMESPACE")]
        namespace: Option<String>,
        /// Helm release name. Default: curie.
        #[arg(long)]
        release: Option<String>,
        /// Helm chart. Default: the version-pinned chart release asset on release builds; local `charts/curie` on dev builds. Pass a path or ref to override.
        #[arg(long)]
        chart: Option<String>,
        /// Host the in-cluster worker uses to reach the stub. Omit to auto-detect
        /// the local IP the kernel would use to reach the cluster.
        #[arg(long)]
        listen_host: Option<String>,
        /// Port the stub binds (0.0.0.0); the worker posts here.
        #[arg(long, default_value_t = 0)]
        listen_port: u16,
        /// Local port the Valkey port-forward binds.
        #[arg(long, default_value_t = 0)]
        valkey_local_port: u16,
        /// Valkey password. Omit to read the release's own password from its
        /// chart Secret. Prefer the CURIE_VALKEY_PASSWORD env var over passing
        /// a real secret on the command line, where it leaks via `ps` and shell
        /// history.
        #[arg(
            long,
            env = "CURIE_VALKEY_PASSWORD",
            hide_env_values = true,
            value_parser = message::cluster_valkey_password
        )]
        valkey_password: Option<String>,
        /// Local port the API port-forward binds (default-channel lookup).
        #[arg(long, default_value_t = 0)]
        api_local_port: u16,
        /// Platform API key for the default-channel lookup. Omit to read the
        /// release's own key from its chart Secret.
        #[arg(long, env = "CURIE_API_KEY", hide_env_values = true, value_parser = message::cluster_api_key)]
        api_key: Option<String>,
        /// Synthetic Slack user id for the enqueued event.
        #[arg(long, default_value = message::DEFAULT_USER)]
        user: String,
        /// Stream the dispatcher enqueues onto.
        #[arg(long, env = "CURIE_STREAM", default_value = message::DEFAULT_STREAM)]
        stream: String,
        /// How long to wait for the worker's reply before printing diagnostics.
        /// Defaults high because the worker kernel can retry a run up to 3 times
        /// with a 90s sandbox-claim timeout each (worst case near 270s of claim
        /// waits alone), so a shorter ceiling can time out while it is still working.
        /// Default: 300 seconds.
        #[arg(long)]
        timeout_secs: Option<u64>,
        /// Print the kubectl commands, stub URL, and enqueue description that a
        /// real run would produce, and exit without executing anything.
        #[arg(long)]
        dry_run: bool,
    },
    /// Run the bundle's `evals/cases.json` through the deployed Kubernetes
    /// release and grade with the same grader `skill eval` uses (the per-tier
    /// parity gate).
    Eval {
        /// Eval case file (default: `evals/cases.json` here, then the recorded
        /// bundle's).
        #[arg(long)]
        cases: Option<PathBuf>,
        /// Run only the case(s) with these ids; repeat to select several.
        /// Omit to run the whole suite. A value that matches no case in the
        /// suite exits 2 (usage), so a mistyped selector fails the gate instead
        /// of greening an empty run.
        #[arg(long = "case-id", value_name = "ID")]
        case_id: Vec<String>,
        /// Slack channel id to send as; must match one of the target agent's
        /// channels. Omit when exactly one channel is bound across all
        /// deployed agents.
        #[arg(long)]
        channel: Option<String>,
        /// Send as this agent's Slack binding (ADR-0168 decision 8): the channel
        /// and the identity come from the binding. Pair with --channel when the
        /// agent answers on several.
        #[arg(long, value_name = "NAME")]
        agent: Option<String>,
        /// Kubernetes namespace of the release. Default: curie.
        #[arg(long, default_value = "curie", env = "CURIE_NAMESPACE")]
        namespace: String,
        /// Helm release name. Default: curie.
        #[arg(long, default_value = "curie")]
        release: String,
        /// Accepted so older command lines still parse. Text-graded cluster eval
        /// does not use it: replies go through the cluster message relay.
        #[arg(long)]
        listen_host: Option<String>,
        /// Accepted so older command lines still parse. Text-graded cluster eval
        /// does not use it: replies go through the cluster message relay.
        #[arg(long, default_value_t = 0)]
        listen_port: u16,
        /// Local port the Valkey port-forward binds.
        /// Default 0 lets kubectl assign an ephemeral local port.
        #[arg(long, default_value_t = 0)]
        valkey_local_port: u16,
        /// Valkey password. Omit to read the release's own password from its
        /// chart Secret. Prefer the CURIE_VALKEY_PASSWORD env var over passing
        /// a real secret on the command line, where it leaks via `ps` and shell
        /// history.
        #[arg(
            long,
            env = "CURIE_VALKEY_PASSWORD",
            hide_env_values = true,
            value_parser = message::cluster_valkey_password
        )]
        valkey_password: Option<String>,
        /// Local port the API port-forward binds. The relay poll and a missing
        /// channel lookup both use it. Default 0 is kernel-assigned, matching
        /// `cluster message`.
        #[arg(long, default_value_t = 0)]
        api_local_port: u16,
        /// Platform API key. It authenticates the relay poll and a missing-channel
        /// lookup. Omit to read the release's own key from its chart Secret.
        #[arg(long, env = "CURIE_API_KEY", hide_env_values = true, value_parser = message::cluster_api_key)]
        api_key: Option<String>,
        /// Synthetic Slack user id for the enqueued events.
        #[arg(long, default_value = message::DEFAULT_USER)]
        user: String,
        /// Stream the dispatcher enqueues onto.
        #[arg(long, env = "CURIE_STREAM", default_value = message::DEFAULT_STREAM)]
        stream: String,
        /// How long to wait for each case's reply. Default: 300 seconds.
        #[arg(long, default_value_t = message::DEFAULT_TIMEOUT_SECS)]
        timeout_secs: u64,
        /// Evaluate under this model instead of the deployed one; repeat to sweep
        /// several models in one run (#526). A sweep triggers a platform eval per
        /// model and reports the per-model pass-rate from `GET /evals/matrix`.
        #[arg(long = "model")]
        model: Vec<String>,
        /// Number of eval cases to run concurrently. Sequential (1) is the only
        /// supported value today; parallel dispatch is tracked in #709, so any
        /// value above 1 is refused rather than silently run sequentially.
        #[arg(long, default_value_t = 1)]
        concurrency: usize,
        #[command(flatten)]
        sampling: EvalSamplingArgs,
        /// Print the kubectl port-forwards and relay poll a real run would use,
        /// and exit without executing anything.
        #[arg(long)]
        dry_run: bool,
    },
    /// Push the bundle to the platform API and deploy it.
    Deploy {
        /// Resolve the agent, environment, and channel from a target declared
        /// in the bundle's `deploy.yaml` (ADR-0089).
        ///
        /// Routing lives in the repository and is a reviewable diff, instead of
        /// flags scattered across whatever invoked this command. Explicit
        /// --agent/--env/--slack-channel still win, so a one-off deploy needs
        /// no committed file.
        #[arg(long, conflicts_with = "agent")]
        target: Option<String>,
        /// Deploy EVERY target `deploy.yaml` declares, dev before prod.
        ///
        /// Onboarding a repository otherwise means one invocation per target,
        /// and forgetting one leaves an agent that exists and never updates.
        /// Ordered dev-first so a run that fails part-way leaves prod on its
        /// previous version rather than ahead of a dev that never landed.
        #[arg(long, conflicts_with_all = ["target", "agent", "env", "slack_channel", "identity"])]
        all_targets: bool,
        /// Deploy under this agent name instead of the manifest's `name`.
        ///
        /// The bundle is unchanged -- only which agent it binds to. This is how
        /// one repository serves a dev agent and a prod agent from the same
        /// artifact, so prod promotes exactly what dev validated (#1166).
        #[arg(long)]
        agent: Option<String>,
        /// Plugin bundle directory.
        #[arg(long, default_value = ".")]
        plugin_dir: PathBuf,
        /// Platform API base URL. Omit to self-plumb a kubectl port-forward to
        /// the release's api service (a loopback tunnel); CURIE_API_URL or an
        /// explicit value direct-dials the given URL with no tunnel.
        #[arg(long, env = "CURIE_API_URL")]
        api_url: Option<String>,
        /// Kubernetes namespace of the release (for the port-forward + key discovery). Default: curie.
        #[arg(long, default_value = "curie", env = "CURIE_NAMESPACE")]
        namespace: String,
        /// Helm release name (for the port-forward + key discovery). Default: curie.
        #[arg(long, default_value = "curie")]
        release: String,
        /// Helm chart used to write per-agent connector Secrets. Default: the
        /// version-pinned chart release asset on release builds; local
        /// `charts/curie` on dev builds.
        #[arg(long)]
        chart: Option<String>,
        /// Platform API key. Omit to auto-discover the release Secret key
        /// (`<release>-secrets`); the discovered key travels only in the
        /// X-API-Key header over the loopback tunnel, never over the cleartext
        /// NodePort proxy (ADR-0057). An explicit value wins.
        #[arg(long, env = "CURIE_API_KEY", hide_env_values = true)]
        api_key: Option<String>,
        /// Slack channel to bind the agent to. On first create it defaults to
        /// C0LOCALDEV; on redeploy the channel is ADDED when the agent is not
        /// already bound to it, never moved and never removed, so omitting the
        /// flag leaves the deployed agent's binding set untouched.
        #[arg(long)]
        slack_channel: Option<String>,
        /// Identity (bot) the Slack binding this deploy writes speaks through
        /// (ADR-0168 decision 8). Overrides the target's `identity`; omitted,
        /// the target's is used, else the installation's own. Needs a channel:
        /// --slack-channel, or the target's slack_channel.
        #[arg(long, value_name = "NAME")]
        identity: Option<String>,
        /// Bind this agent to a GitHub repository (`owner/name`) so pushes to
        /// its dev/prod branches deploy it (ADR-0014).
        ///
        /// A new agent is created bound to it, and an existing agent with no
        /// binding is bound now (#1194 made `repo_full_name` PATCHable and
        /// ADR-0091 dropped the uniqueness, so one repository can build several
        /// agents). An agent already bound to a DIFFERENT repository is NOT
        /// moved, because that would reroute which repository's pushes deploy
        /// it; a warning names the binding it kept.
        #[arg(long = "repo", value_name = "OWNER/NAME")]
        repo: Option<String>,
        /// Deprecated compatibility no-op: coding tools are built in, and an
        /// allowed root GitHub URL in the opening message drives managed
        /// /workspace acquisition.
        #[arg(long, conflicts_with = "no_workspace")]
        workspace: bool,
        /// Deprecated compatibility no-op: coding tools are built in, and an
        /// allowed root GitHub URL in the opening message drives managed
        /// /workspace acquisition.
        #[arg(long, conflicts_with = "workspace")]
        no_workspace: bool,
        /// Target environment. Infers the sole active deployment on redeploy,
        /// or defaults to dev on a first deploy. A `--target` supplies it
        /// instead, and an explicit value wins over the target.
        #[arg(long, value_enum)]
        env: Option<DeployEnv>,
        /// Version label; defaults to <manifest version>-<unix time>.
        #[arg(long)]
        label: Option<String>,
        /// Per-agent connector secrets: values are written to the agent's Helm
        /// Secret through a private values file (never argv). The SandboxClaim
        /// stays names-only. See ADR-0009 / #1488.
        #[arg(long = "secret")]
        secret: Vec<String>,
        /// Local port the self-plumbed API port-forward binds.
        /// Default 0 lets the kernel assign an ephemeral port, matching
        /// `cluster message` and `cluster eval` (#1652 / #1740), so concurrent
        /// deploys cannot collide and a squatted port cannot be inherited.
        #[arg(long, default_value_t = 0)]
        api_local_port: u16,
    },
    // Agent-lifecycle verbs (kill/resume/budget/delete) speak the platform API
    // like `deploy` does. Design decision (#149): extend the existing `cluster`
    // target rather than introduce a new top-level `agent` noun -- these act on a
    // deployed release's agents, so they belong beside `cluster deploy`/`message`
    // and reuse its `--api-url`/`--api-key` surface and agent resolution.
    /// Kill an agent (stop its runs) via the platform API (`POST /agents/{id}/kill`).
    Kill {
        /// Agent name or id to kill.
        agent: String,
        #[command(flatten)]
        conn: ClusterConn,
        /// Confirm this destructive action (required; it stops the agent's runs).
        #[arg(long)]
        yes: bool,
        /// Print what would be done and exit without making a request.
        #[arg(long)]
        dry_run: bool,
    },
    /// Resume a killed agent via the platform API (`POST /agents/{id}/resume`).
    Resume {
        /// Agent name or id to resume.
        agent: String,
        #[command(flatten)]
        conn: ClusterConn,
        /// Print what would be done and exit without making a request.
        #[arg(long)]
        dry_run: bool,
    },
    /// Read or change an agent's model and thinking overrides (`PATCH /agents/{id}`).
    ///
    /// With no flags this inspects. Both fields are nullable operator
    /// overrides of a platform default, so clearing is `--clear-<field>`
    /// (which sends JSON null) and never an empty value, which would skip the
    /// platform default rather than restore it.
    Overrides {
        /// Agent name or id.
        agent: String,
        /// Pin this model for the agent (forwarded as CURIE_MODEL at boot).
        #[arg(long)]
        model: Option<String>,
        /// Clear the model override back to the platform default.
        #[arg(long)]
        clear_model: bool,
        /// Pin the reviewer model used at boot.
        #[arg(long)]
        reviewer_model: Option<String>,
        /// Clear the reviewer model override.
        #[arg(long)]
        clear_reviewer_model: bool,
        /// Pin this thinking depth (e.g. `disabled`, `adaptive`, `enabled:2000`).
        #[arg(long)]
        thinking: Option<String>,
        /// Clear the thinking override back to the platform default.
        #[arg(long)]
        clear_thinking: bool,
        /// Pin this agent's run deadline in seconds (60-43200; platform
        /// default is 1800s).
        #[arg(long)]
        execution_deadline: Option<String>,
        /// Clear the execution-deadline override back to the platform default.
        #[arg(long)]
        clear_execution_deadline: bool,
        /// Pin runner cpu, memory, and ephemeral-storage. JSON object with
        /// requests and limits. Null on the API means the chart block.
        #[arg(long)]
        runner_resources: Option<String>,
        /// Clear the runner resource override back to the chart block.
        #[arg(long)]
        clear_runner_resources: bool,
        /// Turn the agent's remember/update/forget memory tools on or off
        /// (`memory_writes`, #1461). Off stops saving only: stored agent and
        /// channel memory stays readable. Takes effect at the next sandbox boot.
        #[arg(long, value_name = "on|off", value_parser = ["on", "off"])]
        memory_writes: Option<String>,
        /// Let the agent propose memory rules on or off
        /// (`memory_rule_proposals`, #5796, #5801). A factory run reads it at
        /// its next request's completion contract; any other agent at its next
        /// session in a channel, where it also needs --memory-writes on. A
        /// person still accepts any proposed rule; the agent never activates
        /// one itself.
        #[arg(long, value_name = "on|off", value_parser = ["on", "off"])]
        memory_rule_proposals: Option<String>,
        #[command(flatten)]
        conn: ClusterConn,
        /// Print what would be done and exit without making a request.
        #[arg(long)]
        dry_run: bool,
    },
    /// Read or set one agent's publication policy (`PATCH /agents/{id}`).
    ///
    /// With no change flags this inspects. `approve` is the default and keeps
    /// the human gate. `auto` lets the platform resolve that same approval.
    PublicationPolicy {
        /// Agent name or id.
        agent: String,
        /// `approve` or `auto`.
        #[arg(long, value_parser = ["approve", "auto"])]
        policy: Option<String>,
        /// Open the pull request as a draft. Only applied while policy is auto.
        #[arg(long, conflicts_with = "no_draft")]
        draft: bool,
        /// Open the pull request ready for review.
        #[arg(long)]
        no_draft: bool,
        /// Required branch prefix, ending in `/`.
        #[arg(long, conflicts_with = "clear_branch_prefix")]
        branch_prefix: Option<String>,
        /// Remove the branch prefix.
        #[arg(long)]
        clear_branch_prefix: bool,
        #[command(flatten)]
        conn: ClusterConn,
        /// Print what would be done and exit without making a request.
        #[arg(long)]
        dry_run: bool,
    },
    /// Read or set the Slack channel one agent's factory runs post progress to
    /// (`PATCH /agents/{id}`, `factory_slack_channel`).
    ///
    /// This is its own verb, not a flag on `curie cluster factory`: that
    /// command configures release-wide Helm intake, has no API connection and
    /// no agent argument, so a per-agent setting there would be ambiguous.
    ///
    /// With no destination flag this inspects. The agent must already hold exactly
    /// one Slack binding with an identity for the channel; add it first with
    /// `curie cluster surfaces <agent> --add slack=<CHANNEL_ID>` (when another
    /// agent already holds the default Slack identity on that channel, add it
    /// under a free declared identity with `--adapter <identity>`), or, when
    /// the channel is bound under several identities, remove the extra with
    /// `curie cluster surfaces <agent> --remove slack=<CHANNEL_ID> --adapter
    /// <identity>`. Binding it is a separate decision because it also makes
    /// the agent answer there.
    ///
    /// `--no-slack-channel` clears the configured progress channel: the
    /// progress lane stops rooting runs there and stops replying and editing
    /// cards in the threads it already rooted. A thread that a Slack kickoff
    /// started keeps its own progress either way.
    FactoryProgress {
        /// Agent name or id.
        agent: String,
        /// Post progress to this Slack channel id (public C..., private G...).
        #[arg(
            long,
            value_name = "CHANNEL_ID",
            group = "factory_progress_destination"
        )]
        slack_channel: Option<String>,
        /// Clear the configured progress channel.
        #[arg(long, group = "factory_progress_destination")]
        no_slack_channel: bool,
        /// Use this workspace-public Slack channel for run progress and steering. This clears the previous progress channel.
        #[arg(
            long,
            value_name = "CHANNEL_ID",
            group = "factory_progress_destination"
        )]
        public_slack_channel: Option<String>,
        /// Clear the workspace-public run channel.
        #[arg(long, group = "factory_progress_destination")]
        no_public_slack_channel: bool,
        #[command(flatten)]
        conn: ClusterConn,
        /// Print what would be done and exit without making a request.
        #[arg(long)]
        dry_run: bool,
    },
    /// Read or change one factory's autonomy policy
    /// (`/agents/{id}/factory-autonomy`, ADR 0299).
    ///
    /// With no change flag this reads: the factory default, each enrolled CI
    /// workflow with its effective level and whether it is inherited or an
    /// explicit override, who changed each and when, and what every level
    /// means. Each write is a compare-and-set on the policy version; a stale
    /// write changes nothing, prints the current version and value and the
    /// command to retry, and exits 5. `--dry-run` reads the policy and prints
    /// the request it would send without writing.
    FactoryAutonomy {
        #[command(flatten)]
        change: FactoryAutonomyArgs,
        #[command(flatten)]
        conn: ClusterConn,
        /// Read the policy and print the request without writing.
        #[arg(long)]
        dry_run: bool,
    },
    /// List, add, or remove an agent's surfaces
    /// (`/agents/{id}/channels`).
    ///
    /// With no flags this lists. An agent holds one or more bindings
    /// (ADR-0118), so exactly one `--add` OR one `--remove` is applied per
    /// invocation: the API has no batch endpoint, and a half-applied batch
    /// would leave the operator guessing what took.
    Surfaces {
        /// Agent name or id.
        agent: String,
        /// Add this surface, as KIND=ADDRESS (e.g. slack=C0EXAMPLE1).
        #[arg(long, value_name = "KIND=ADDRESS")]
        add: Option<String>,
        /// Reply HTTP endpoint for a non-Slack adapter. Requires --adapter.
        #[arg(long, requires_all = ["add", "adapter"])]
        endpoint: Option<String>,
        /// Identity for a Slack surface (default: default), or the worker
        /// credential selector for a non-Slack adapter.
        #[arg(long)]
        adapter: Option<String>,
        /// The label that starts factory work through the added tracker
        /// surface (github, gitlab, jira or linear), so two agents can share one
        /// location. Without it the surface serves the configured tracker
        /// label. Set only when a surface is added.
        #[arg(long, value_name = "LABEL", requires = "add")]
        label: Option<String>,
        /// Remove this surface, as KIND=ADDRESS. The API refuses to remove an
        /// agent's final surface.
        #[arg(long, value_name = "KIND=ADDRESS", conflicts_with = "add")]
        remove: Option<String>,
        #[command(flatten)]
        conn: ClusterConn,
        /// Print what would be done and exit without making a request.
        #[arg(long)]
        dry_run: bool,
    },
    /// Show, set, or clear who may talk to the bot through one surface
    /// (`PUT /agents/{id}/channels/callers`, ADR 0175).
    ///
    /// With neither `--set` nor `--clear` this shows the list. `--set`
    /// replaces it with exactly the ids given; `--clear` removes it so
    /// everyone may talk to the bot again. Anyone not on a list gets no
    /// reply at all. Editing the list does not revoke the surface's adapter
    /// token.
    Callers {
        /// Agent name or id.
        agent: String,
        /// The surface, as KIND=ADDRESS (e.g. slack=C0EXAMPLE1).
        #[arg(long, value_name = "KIND=ADDRESS")]
        surface: String,
        /// The Slack identity whose route to select when several share the
        /// surface (default: the one route on it).
        #[arg(long)]
        adapter: Option<String>,
        /// Allow exactly these caller ids, comma separated: Slack user or bot
        /// ids for a Slack surface, bare email addresses for an email one.
        /// Replaces the whole list.
        #[arg(
            long,
            value_name = "ID[,ID...]",
            value_delimiter = ',',
            conflicts_with = "clear"
        )]
        set: Vec<String>,
        /// Remove the list, so everyone may talk to the bot again.
        #[arg(long)]
        clear: bool,
        #[command(flatten)]
        conn: ClusterConn,
        /// Print what would be done and exit without making a request.
        #[arg(long)]
        dry_run: bool,
    },
    /// Show or change which IdP teams may invoke the agent and approve for it
    /// (`GET`/`PUT /agents/{id}/access-policy`, ADR 0220).
    ///
    /// With no team flag this shows the policy. A team is named by its id, as
    /// `GET /teams` lists it, and must be an IdP group team of the agent's
    /// tenant. A role left unmentioned keeps its team. The write sends back
    /// the version it read, so a concurrent change is refused rather than
    /// overwritten. Each configured role is enforced on every channel.
    AccessPolicy {
        /// Agent name or id.
        agent: String,
        /// The team whose members may start a turn with the agent.
        #[arg(long, value_name = "TEAM_ID", conflicts_with = "clear_invocation_team")]
        invocation_team: Option<String>,
        /// The team whose members may resolve the agent's approvals.
        #[arg(long, value_name = "TEAM_ID", conflicts_with = "clear_approver_team")]
        approver_team: Option<String>,
        /// Remove the invocation team, so today's caller rules apply.
        #[arg(long)]
        clear_invocation_team: bool,
        /// Remove the approver team, so each route's approvers apply.
        #[arg(long)]
        clear_approver_team: bool,
        #[command(flatten)]
        conn: ClusterConn,
        /// Print what would be done and exit without making a request.
        #[arg(long)]
        dry_run: bool,
    },
    /// Adopt, inspect, replace or retire a tenant HTTP identity authority.
    IdentityAuthority {
        #[arg(value_parser = ["list", "get", "adopt", "replace", "retire"])]
        action: String,
        #[arg(long, value_name = "UUID", required_if_eq_any = [
            ("action", "get"), ("action", "adopt"), ("action", "replace"), ("action", "retire")
        ])]
        tenant: Option<uuid::Uuid>,
        /// Mutation JSON with request_id and expected versions. Never a literal bearer.
        #[arg(long, required_if_eq_any = [
            ("action", "adopt"), ("action", "replace"), ("action", "retire")
        ])]
        apply: Option<std::path::PathBuf>,
        #[arg(long)]
        after: Option<uuid::Uuid>,
        #[command(flatten)]
        conn: ClusterConn,
        #[arg(long)]
        dry_run: bool,
    },
    /// Set, inspect or remove issuer group filters for an agent role.
    RoleFilter {
        #[arg(value_parser = ["list", "set", "remove"])]
        action: String,
        #[arg(long)]
        tenant: uuid::Uuid,
        #[arg(long)]
        agent: uuid::Uuid,
        #[arg(long, value_parser = ["invocation", "approver"],
            required_if_eq_any = [("action", "set"), ("action", "remove")])]
        role: Option<String>,
        /// Mutation JSON with request_id, expected_version and groups for set.
        #[arg(long, required_if_eq_any = [("action", "set"), ("action", "remove")])]
        apply: Option<std::path::PathBuf>,
        #[command(flatten)]
        conn: ClusterConn,
        #[arg(long)]
        dry_run: bool,
    },
    /// Show the accounts people linked to themselves (Slack, GitHub), or remove one link.
    ///
    /// A person links their own accounts from the private message a factory
    /// thread sends them (ADR 0322). A removed link stops counting at the next
    /// message, and the person can link that account again.
    AccountLinks {
        /// Tenant whose links to show. The default is the installation's own.
        #[arg(long, default_value = "00000000-0000-0000-0000-000000000001")]
        tenant: uuid::Uuid,
        /// Remove this link. The list shows the id of each link.
        #[arg(long, value_name = "LINK_ID")]
        unlink: Option<uuid::Uuid>,
        #[command(flatten)]
        conn: ClusterConn,
        /// Print what would be done and exit without making a request.
        #[arg(long)]
        dry_run: bool,
    },
    /// Inspect tenant identities or apply IdP configuration, namespace or team JSON.
    /// Writes use the API's expected-version contract; links and people are read-only.
    Directory {
        #[arg(long)]
        tenant: uuid::Uuid,
        #[arg(long, value_parser = ["config", "people", "links", "namespaces", "teams"])]
        resource: String,
        /// JSON request file. Config uses PUT; namespaces and teams use POST.
        #[arg(long)]
        apply: Option<std::path::PathBuf>,
        /// Continue a bounded people, links or namespaces page.
        #[arg(long)]
        after: Option<uuid::Uuid>,
        #[command(flatten)]
        conn: ClusterConn,
        #[arg(long)]
        dry_run: bool,
    },
    /// Mint or inspect the mail adapter's channel token
    /// (`POST /channels/token`).
    ///
    /// Writes the Secret the adapter actually reads (chart Secret or
    /// `mailAdapter.channelTokenExistingSecret`), rolls the adapter, prints
    /// `exp`, and never prints the token. `--show-exp` is read-only.
    ChannelToken {
        /// Agent name or id that owns the binding.
        agent: String,
        /// Channel kind to mint for (e.g. email). Required unless --show-exp.
        #[arg(long)]
        kind: Option<String>,
        /// Channel address to mint for (e.g. the inbox). Required unless --show-exp.
        #[arg(long)]
        address: Option<String>,
        /// Token lifetime: 7d, 24h, 60m, or seconds. Default 7d; at most 7 days.
        #[arg(long, default_value = crate_channel_token::DEFAULT_TTL)]
        ttl: String,
        /// Print the installed token's exp and whether the platform still
        /// accepts it. Read-only: no mint, no write.
        #[arg(long)]
        show_exp: bool,
        #[command(flatten)]
        conn: ClusterConn,
        /// Print what would be done and exit without making a request.
        #[arg(long)]
        dry_run: bool,
    },
    /// Update an agent's budget, preserving unspecified limits.
    Budget {
        /// Agent name or id.
        agent: String,
        /// Most USD one run may spend, by the agent SDK's own estimate. Every
        /// start counts from zero: a new ticket, a CI fix or a follow-up
        /// message. There is no daily total. Must be > 0.
        #[arg(long, required_unless_present = "output_tokens")]
        limit: Option<f64>,
        /// Most output tokens one run may produce. Must be > 0 and at most
        /// 2147483647.
        #[arg(long, required_unless_present = "limit")]
        output_tokens: Option<u64>,
        #[command(flatten)]
        conn: ClusterConn,
        /// Print what would be done and exit without making a request.
        #[arg(long)]
        dry_run: bool,
    },
    /// Force a stuck thread's sandbox to be released via the platform API
    /// (`POST /agents/{id}/threads/{thread_key}/reset`, #737). The worker's
    /// next maintenance tick deletes the thread's claim and route, so its next
    /// message cold-creates a fresh sandbox instead of adopting one that may be
    /// running stale env. Interrupts a live turn on the thread first, so it
    /// requires --yes; does not delete conversation history.
    ResetThread {
        /// Agent name or id (scopes the action; the release is thread-keyed).
        agent: String,
        /// The worker's composed key: kind[:identity]:channel:thread-ts, each
        /// part percent-encoded; identity only when the route names one other
        /// than `default` (e.g. slack:C0EXAMPLE1:1700000000.000100).
        #[arg(long, value_name = "THREAD_KEY")]
        thread_key: String,
        #[command(flatten)]
        conn: ClusterConn,
        /// Confirm the action; it interrupts any live turn on the thread.
        #[arg(long)]
        yes: bool,
        /// Print what would be done and exit without making a request.
        #[arg(long)]
        dry_run: bool,
    },
    /// Delete an agent via the platform API (`DELETE /agents/{id}`).
    Delete {
        /// Agent name or id to delete.
        agent: String,
        #[command(flatten)]
        conn: ClusterConn,
        /// Confirm this destructive action (required; it permanently deletes the agent).
        #[arg(long)]
        yes: bool,
        /// Print what would be done and exit without making a request.
        #[arg(long)]
        dry_run: bool,
    },
    /// List factory work item outcomes (`GET /work-items`), or read one with
    /// its live CI (`GET /work-items/{id}`).
    WorkItems {
        /// Work item id to read. Omit to list.
        #[arg(value_name = "ID")]
        id: Option<String>,
        /// Scope to one agent (name or id).
        #[arg(long, value_name = "NAME_OR_ID", conflicts_with = "rerun")]
        agent: Option<String>,
        /// Operator retry of the work item's failed request
        /// (`POST /work-items/{id}/retry`). Requires the ID, --request-id,
        /// --expected-version and --reason, and --yes for a real call.
        #[arg(long)]
        rerun: bool,
        /// Idempotency key (a UUID) for --rerun; replaying it returns the
        /// stored result.
        #[arg(long, value_name = "UUID", requires = "rerun")]
        request_id: Option<String>,
        /// The work item version you read (--rerun refuses when it moved).
        #[arg(
            long,
            value_name = "N",
            requires = "rerun",
            value_parser = clap::value_parser!(u64).range(1..)
        )]
        expected_version: Option<u64>,
        /// Why the operator reruns it, 1 to 500 characters (--rerun).
        #[arg(long, value_name = "TEXT", requires = "rerun")]
        reason: Option<String>,
        #[command(flatten)]
        conn: ClusterConn,
        /// Confirm a real --rerun; without it the call is refused.
        #[arg(long, requires = "rerun")]
        yes: bool,
        /// Print what would be requested and exit without making a request.
        /// With --rerun, ask the API for the exact plan and write nothing.
        #[arg(long)]
        dry_run: bool,
    },
    /// List each cron hook on the in-force deployment (`GET /schedules`).
    Schedules {
        /// Scope to one agent (name or id). Omit to list every deployed agent.
        #[arg(long, value_name = "NAME_OR_ID")]
        agent: Option<String>,
        /// Pause one named cron hook on the selected agent.
        #[arg(
            long,
            value_name = "HOOK",
            conflicts_with = "resume",
            requires = "agent"
        )]
        pause: Option<String>,
        /// Resume one named cron hook on the selected agent.
        #[arg(
            long,
            value_name = "HOOK",
            conflicts_with = "pause",
            requires = "agent"
        )]
        resume: Option<String>,
        #[command(flatten)]
        conn: ClusterConn,
        /// Print what would be requested and exit without making a request.
        #[arg(long)]
        dry_run: bool,
    },
    /// Fire a declared cron hook now or read a durable run record.
    Hook {
        #[command(subcommand)]
        action: ClusterHookAction,
        #[command(flatten)]
        conn: ClusterHookConn,
    },
    /// List an agent's immutable versions (`GET /agents/{id}/versions`).
    Versions {
        #[command(flatten)]
        target: ClusterAgentTarget,
    },
    /// Manage an agent's webhook partitions and source bindings. Not cron triggers: see
    /// `schedules` and `hook fire`.
    Hooks {
        #[command(subcommand)]
        action: ClusterHooksAction,
    },
    /// List an agent's individual facts and memory log. `--channel KIND=ADDRESS`
    /// selects one bound channel; `--delete FACT_ID` removes one fact.
    /// `--add <content>` seeds an operator-authored record; a fresh session is
    /// required before it is injected at boot. `--guidance` shows the guidance
    /// the agent gets beside its memory tools, `--guidance-from <file>` replaces
    /// it and `--reset-guidance` restores the platform default.
    Memory {
        #[command(flatten)]
        target: ClusterAgentTarget,
        /// Append this content as an operator-authored memory record.
        #[arg(long, value_name = "CONTENT", conflicts_with_all = ["delete", "channel"])]
        add: Option<String>,
        /// Delete this fact from agent memory, or the selected channel.
        #[arg(long, value_name = "FACT_ID", conflicts_with_all = ["add", "guidance", "guidance_from", "reset_guidance"])]
        delete: Option<String>,
        /// Select the facts of this exact bound channel pair.
        #[arg(long, value_name = "KIND=ADDRESS", conflicts_with_all = ["add", "guidance", "guidance_from", "reset_guidance"])]
        channel: Option<String>,
        #[command(flatten)]
        guidance: MemoryGuidanceArgs,
        #[command(flatten)]
        rules: MemoryRuleArgs,
    },
    /// The action ledger and its undo: list and read an agent's recorded
    /// actions, ask for an undo, and read an execution's receipt.
    Actions {
        #[command(subcommand)]
        verb: ActionsCommand<ClusterConn>,
    },
    /// A protected hook's remediation policy: show it, apply a document, arm,
    /// disarm or remove it, or close an open circuit breaker. Writes run as the
    /// operator principal in CURIE_APPROVAL_PRINCIPAL_TOKEN; apply and arm also
    /// need the remediation authority in CURIE_REMEDIATION_AUTHORITY_KEY.
    RemediationPolicy {
        #[command(subcommand)]
        verb: RemediationPolicyCommand<ClusterConn>,
    },
    /// The operator receipt of each remediation nomination: list them, or show
    /// one with its stage, authority and code. Read only.
    Remediation {
        #[command(subcommand)]
        verb: RemediationCommand<ClusterConn>,
    },
    /// Record a remediation qualification and run its verifier against an
    /// allowed target. Writes run as the operator principal in
    /// CURIE_APPROVAL_PRINCIPAL_TOKEN.
    RemediationQualification {
        #[command(subcommand)]
        verb: RemediationQualificationCommand<ClusterConn>,
    },
    /// Co-worker teams administration (`POST /coworker-teams/backfill`, ADR 0307).
    CoworkerTeams {
        #[command(subcommand)]
        verb: CoworkerTeamsCommand<ClusterConn>,
    },
    /// The human-in-the-loop plane: list and resolve pending approval records,
    /// and view or set the tools whose calls require approval. Which channel an
    /// approval posts to, and who may resolve it, come from the agent's approval
    /// route bindings; `curie guide` explains the whole plane.
    Approvals {
        #[command(flatten)]
        target: ClusterAgentTarget,
        /// Tool name to gate behind approval (repeatable). Omit to show current gates.
        #[arg(long = "gate", value_name = "TOOL")]
        gate: Vec<String>,
        /// Clear all approval gates on the agent.
        #[arg(long)]
        clear: bool,
        /// List the agent's pending approval records instead of the gate config.
        #[arg(long)]
        list: bool,
        /// Resolve the approval with this id (approve by default). Authentication
        /// comes from CURIE_APPROVAL_PRINCIPAL_TOKEN.
        #[arg(long, value_name = "APPROVAL_ID")]
        resolve: Option<String>,
        /// Reject instead of approve (with --resolve).
        #[arg(long)]
        reject: bool,
        /// Optional note recorded with the resolution (with --resolve).
        #[arg(long)]
        note: Option<String>,
        /// The source revision you verified against the source document (with
        /// --resolve). Required to approve an approval whose signed preparation
        /// flags AI-transcribed content; it must equal the revision shown by --list.
        #[arg(long, value_name = "REVISION")]
        source_revision: Option<String>,
        /// Administratively mint a reusable, subject-bound operator principal.
        /// The token is delivered once; export it as
        /// CURIE_APPROVAL_PRINCIPAL_TOKEN before resolving.
        #[arg(long, value_name = "SUBJECT")]
        mint_operator_principal: Option<String>,
        /// Administratively mint a reusable, subject-bound remediation operator
        /// principal (scope remediation.administer) for remediation policy,
        /// breaker, and qualification writes. The token is delivered once;
        /// export it as CURIE_APPROVAL_PRINCIPAL_TOKEN for those writes. It
        /// cannot resolve approvals.
        #[arg(long, value_name = "SUBJECT")]
        mint_remediation_principal: Option<String>,
        /// Administratively mint a single-use, subject-bound Console login code.
        #[arg(long, value_name = "SUBJECT")]
        mint_console_login_code: Option<String>,
        /// Bind a manifest route's verified Slack resolution card, as
        /// NAME=CHANNEL (e.g. deal_desk=C0123ABCD). Repeatable. A write REPLACES
        /// the whole route map, like --gate does for tool gates.
        #[arg(long = "route-resolution", value_name = "NAME=CHANNEL")]
        route_resolution: Vec<String>,
        /// Narrow WHO may resolve a route, independently of its resolution target,
        /// as NAME=users:U1,U2 or NAME=group:S1. Repeatable. Omit to leave the
        /// resolution card's channel members as the approvers.
        #[arg(long = "route-approvers", value_name = "NAME=KIND:VALUES")]
        route_approvers: Vec<String>,
        /// Read the whole route map from a JSON file, e.g.
        /// {"deal_desk":{"resolution":{"kind":"slack","address":"C0123ABCD"}}}.
        /// Notifications, including endpoint+adapter transport, are declared in
        /// this strict map. The repeatable override flags apply on top of it.
        #[arg(long = "routes-from", value_name = "FILE")]
        routes_from: Option<PathBuf>,
        /// Show the agent's approval route bindings instead of its tool gates.
        #[arg(long)]
        list_routes: bool,
        /// Remove every approval route binding on the agent.
        #[arg(long)]
        clear_routes: bool,
        #[command(flatten)]
        recovery: ApprovalRecoveryArgs,
        #[command(flatten)]
        routes_version: ApprovalRoutesVersionArgs,
        #[command(flatten)]
        requester: RequesterIdentityArgs,
    },
}
