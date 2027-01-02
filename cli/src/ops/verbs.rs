//! `curie cluster status | down` plus the release, secret, service-URL and
//! observability discovery those verbs (and the rest of the CLI) read through.

use anyhow::{bail, Context, Result};

#[allow(unused_imports)]
use super::{command::*, convergence, providers::*, up::*};

pub struct DownOpts {
    pub common: CommonOpts,
    pub yes: bool,
}

pub struct RollbackOpts {
    pub common: CommonOpts,
    /// An operator-named revision. `None` lets [`select_rollback_revision`] pick
    /// the serving revision beneath an unfinished latest revision, or the
    /// newest prior `deployed`/`superseded` revision (#1899, #4335).
    pub revision: Option<u32>,
    /// Admit a `--revision` whose status is not `deployed`/`superseded`. Refused
    /// without this flag, since helm never finished applying such a revision.
    pub allow_failed_revision: bool,
    pub yes: bool,
    /// Test-only negative control for #2296: skip the schema compatibility
    /// gate so the status filter's unsafe target is handed to Helm.
    /// The clap path never sets this.
    pub disable_schema_gate: bool,
    /// Operator-asserted live Alembic revision. The schema window still runs.
    pub live_schema_revision: Option<String>,
}

/// The version declared by the chart at `chart`, read from its own `Chart.yaml`.
///
/// `helm show chart` accepts every reference form `--chart` does -- a
/// directory, a `.tgz`, a repo ref -- so this is the version of the chart that
/// was actually rendered rather than one guessed from the reference's spelling.
///
/// A non-zero exit is fatal on purpose: this feeds the CHART VERSION MISMATCH
/// comparison, and failing open to a guessed version would raise (or suppress)
/// that warning about a chart nothing looked at (#1352).
pub async fn chart_version(chart: &str) -> Result<String> {
    let cmd = OpsCommand::new("helm", vec![plain("show"), plain("chart"), plain(chart)]);
    let (ok, out, err) = run_capture(&cmd).await?;
    if !ok {
        bail!("could not read the chart version of {chart}: {err}");
    }
    let chart_yaml: serde_json::Value = serde_norway::from_str(&out)
        .with_context(|| format!("could not parse the Chart.yaml of {chart}"))?;
    chart_yaml
        .get("version")
        .and_then(|version| version.as_str())
        .map(str::to_string)
        .with_context(|| format!("the Chart.yaml of {chart} declares no version"))
}

/// The read-only commands `curie cluster status` runs (and prints under `--dry-run`).
///
/// Pure: the caller resolves the release's [`ReleaseFullname`] and passes it in
/// (live for a real run, [`chart_fullname`] under `--dry-run`), so this builder
/// still makes no cluster call of its own.
pub fn status_commands(o: &CommonOpts, fullname: &ReleaseFullname) -> Vec<OpsCommand> {
    let mut commands = vec![
        helm_status_cmd(o),
        pods_cmd(o),
        svc_cmd(o, fullname, "ui"),
        svc_cmd(o, fullname, "langfuse-web"),
        kubeconfig_host_cmd(),
    ];
    commands.extend(convergence::dry_run_commands(o));
    commands
}

fn helm_status_cmd(o: &CommonOpts) -> OpsCommand {
    OpsCommand::new(
        "helm",
        vec![
            plain("status"),
            plain(&o.release),
            plain("-n"),
            plain(&o.namespace),
        ],
    )
}

fn pods_cmd(o: &CommonOpts) -> OpsCommand {
    OpsCommand::new(
        "kubectl",
        vec![
            plain("get"),
            plain("pods"),
            plain("-n"),
            plain(&o.namespace),
            plain("-o"),
            plain("json"),
        ],
    )
}

/// `kubectl get svc <fullname>-<suffix> -n <ns> -o json`.
///
/// The choke point for every release Service the CLI reads. It takes a resolved
/// [`ReleaseFullname`], never the release name: the chart names each Service
/// `{{ include "curie.fullname" . }}-<component>`, which equals
/// `<release>-<component>` only when the release name happens to contain the
/// chart name (#1533).
pub(super) fn svc_cmd(o: &CommonOpts, fullname: &ReleaseFullname, suffix: &str) -> OpsCommand {
    OpsCommand::new(
        "kubectl",
        vec![
            plain("get"),
            plain("svc"),
            plain(fullname.resource(suffix)),
            plain("-n"),
            plain(&o.namespace),
            plain("-o"),
            plain("json"),
        ],
    )
}

/// `kubectl config view --minify -o jsonpath={...server}`: the current-context
/// API-server URL. The one canonical builder (#497) shared by the ops egress-IP
/// resolution and the message driver's advertise-host detection.
pub(crate) fn kubeconfig_host_cmd() -> OpsCommand {
    OpsCommand::new(
        "kubectl",
        vec![
            plain("config"),
            plain("view"),
            plain("--minify"),
            plain("-o"),
            plain("jsonpath={.clusters[0].cluster.server}"),
        ],
    )
}

pub(crate) fn nodes_cmd() -> OpsCommand {
    OpsCommand::new(
        "kubectl",
        vec![plain("get"), plain("nodes"), plain("-o"), plain("json")],
    )
}

/// `helm uninstall` then a namespace sweep of only the namespaces THIS release
/// created (runtime sandboxes, PVCs and job pods Helm does not own). #707: the
/// sweep is scoped by the ownership labels `up` stamped rather than a hardcoded
/// namespace pair, so a pre-existing (unlabeled) namespace is never deleted.
/// `--ignore-not-found` keeps a partial teardown re-runnable and the label
/// selector tolerates zero matches. CRDs are never targeted (retention is
/// by-construction).
///
/// #1654: the selector is the CONJUNCTION of both ownership labels
/// (`curietech.ai/created-by=<release>,curietech.ai/created-in=<namespace>`),
/// because a release name alone is not an identity on a shared cluster. Two
/// independent installs normally both take the default release name `curie`
/// while living in different install namespaces, so a `created-by`-only
/// selector matched the OTHER install's namespaces and one `cluster down`
/// deleted them (observed live: `agent-sandbox-system` stamped
/// `created-by=curie` but annotated `meta.helm.sh/release-namespace: curie-other`,
/// i.e. owned by a different release, swept anyway). The identity is therefore
/// the PAIR (release name, install namespace), and both terms are required.
///
/// A namespace stamped by an older CLI carries only `created-by` and so does
/// NOT match this selector: that is deliberate. The sweep fails safe toward
/// retention rather than deleting a namespace whose owner cannot be
/// established; there is no fallback selector, since a fallback is exactly the
/// cross-release delete #1654 reports.
const OWNED_NAMESPACE_SWEEP_TIMEOUT: &str = "300s";

pub fn down_commands(o: &CommonOpts) -> Vec<OpsCommand> {
    vec![
        OpsCommand::new(
            "helm",
            vec![
                plain("uninstall"),
                plain(&o.release),
                plain("-n"),
                plain(&o.namespace),
            ],
        ),
        OpsCommand::new(
            "kubectl",
            vec![
                plain("delete"),
                plain("namespace"),
                plain("-l"),
                plain(format!(
                    "curietech.ai/created-by={},curietech.ai/created-in={}",
                    o.release, o.namespace
                )),
                plain("--ignore-not-found"),
                plain(format!("--timeout={OWNED_NAMESPACE_SWEEP_TIMEOUT}")),
            ],
        ),
    ]
}

/// Outcome of the `helm uninstall` teardown step. `Absent` is the existing
/// already-absent ("not found") case, which counts as done, never outstanding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HelmOutcome {
    Removed,
    Absent,
    Failed,
}

/// Outcome of the label-scoped namespace sweep step. `NoMatch` (#768) is the
/// zero-match case: the selector's `kubectl delete` exits 0 (success) but
/// deleted nothing, because it printed nothing to stdout. This happens by
/// design when Curie was installed into a PRE-EXISTING namespace (#707
/// deliberately leaves that namespace unlabeled, so it is never a sweep
/// target). `NoMatch` counts as a completed step, same as `Removed`
/// (`outstanding_steps` never re-queues it), but it is NOT the same as
/// `Removed` for messaging: a `NoMatch` sweep stopped no compute, so
/// `teardown_result` must not describe it as "swept".
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SweepOutcome {
    Removed,
    NoMatch,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HookOutcome {
    Removed,
    NoMatch,
    Failed,
}

/// A teardown step that can remain outstanding after a fail-forward `down`.
#[derive(Debug, PartialEq, Eq)]
enum TeardownStep {
    HelmUninstall,
    HookCleanup,
    NamespaceSweep,
}

/// Pure decision (#767): which teardown steps did NOT complete. A `Removed` or
/// `Absent` helm is done; a `Failed` helm leaves `HelmUninstall` outstanding. A
/// `Removed` sweep is done; a `Failed` sweep leaves `NamespaceSweep`
/// outstanding. Order matches `down_commands` (helm before sweep).
fn outstanding_steps(
    helm: HelmOutcome,
    hooks: HookOutcome,
    sweep: SweepOutcome,
) -> Vec<TeardownStep> {
    let mut out = Vec::new();
    if matches!(helm, HelmOutcome::Failed) {
        out.push(TeardownStep::HelmUninstall);
    }
    if matches!(hooks, HookOutcome::Failed) {
        out.push(TeardownStep::HookCleanup);
    }
    if matches!(sweep, SweepOutcome::Failed) {
        out.push(TeardownStep::NamespaceSweep);
    }
    out
}

/// Pure builder (#767, aggregation #768): the exact copy-pasteable resume
/// command for the outstanding steps, mapping each back to its
/// `down_commands(o)` entry (index 0 = HelmUninstall, 1 = NamespaceSweep).
///
/// When BOTH steps are outstanding the emitted ORDER matches `down()`'s own
/// execution order: the HELM UNINSTALL FIRST, then the namespace sweep. Helm
/// first because Helm stores its release metadata as Secrets INSIDE the
/// release namespace, and this chart owns cluster-scoped resources
/// (ClusterRole/ClusterRoleBinding). Sweeping the namespace first would destroy
/// that metadata, the following `helm uninstall` would report "not found"
/// (which this code reads as already-absent success), and the cluster-scoped
/// resources would be orphaned with no cleanup path.
///
/// #768: a plain "; " join runs both commands unconditionally (the compute-
/// stopping sweep is never skipped by a repeated helm failure), but a shell
/// only returns the LAST command's exit status, so an agent or CI executing
/// the resume line verbatim could read exit 0 even though helm failed. A
/// naive "&&" join would fix the status but reintroduce the fail-hard hazard
/// this whole feature exists to remove (a repeated helm failure would again
/// skip the sweep). Instead the two-step remainder is wrapped so each
/// command's status is captured into its own shell variable, both commands
/// still run unconditionally, and the final expression is nonzero UNLESS both
/// succeeded -- runs-both-aggregates-nonzero, not runs-both-or-skips-second.
///
/// The argv itself comes from `down_commands`, which stays the single source of
/// truth for the teardown commands, so the resume line cannot drift from what
/// would actually finish the job. A single-step remainder is one command with
/// no wrapper; an empty remainder yields the empty string.
fn resume_command(remaining: &[TeardownStep], o: &CommonOpts) -> String {
    let cmds = down_commands(o);
    let mut steps: Vec<&TeardownStep> = remaining.iter().collect();
    // Helm before sweep, matching `down_commands` execution order.
    steps.sort_by_key(|step| match step {
        TeardownStep::HelmUninstall => 0,
        TeardownStep::HookCleanup => 1,
        TeardownStep::NamespaceSweep => 2,
    });
    let lines: Vec<String> = steps
        .iter()
        .map(|step| match step {
            TeardownStep::HelmUninstall => cmds[0].display(),
            TeardownStep::HookCleanup => hook_cleanup_resume_command(o),
            TeardownStep::NamespaceSweep => cmds[1].display(),
        })
        .collect();
    match lines.as_slice() {
        [] => String::new(),
        [only] => only.clone(),
        [first, second] => {
            format!("{first}; s1=$?; {second}; s2=$?; [ \"$s1\" -eq 0 ] && [ \"$s2\" -eq 0 ]")
        }
        _ => {
            let mut command = String::new();
            for (index, line) in lines.iter().enumerate() {
                let number = index + 1;
                if !command.is_empty() {
                    command.push_str("; ");
                }
                command.push_str(line);
                command.push_str(&format!("; s{number}=$?"));
            }
            command.push_str("; ");
            command.push_str(
                &(1..=lines.len())
                    .map(|number| format!("[ \"$s{number}\" -eq 0 ]"))
                    .collect::<Vec<_>>()
                    .join(" && "),
            );
            command
        }
    }
}

/// Classifies whether a shelled-out `helm`/`kubectl` subprocess's stderr names a
/// transient connectivity failure (the API server was unreachable) rather than a
/// permanent one (RBAC, authz, invalid context, a failed hook). Subprocess-stderr
/// sibling of `crate::exit::is_transient_reqwest`, the HTTP-client side's single
/// definition of unreachable; the two cover the two transports and should stay
/// conceptually aligned. Only CONCRETE network signatures count: Helm wraps
/// permanent auth/exec-plugin/kubeconfig errors as `Kubernetes cluster
/// unreachable: ...`, so a bare `unreachable`/`timeout` prefix is not a reliable
/// transient signal and is deliberately excluded (a permanent error wearing that
/// generic prefix must classify false).
///
/// A host RESOLUTION failure is a permanent override checked BEFORE the marker
/// scan: `dial tcp: lookup bad-host: no such host` carries the `dial tcp`
/// connectivity marker but names a kubeconfig hostname that does not resolve,
/// a deterministic configuration error that retrying can never fix. The
/// override list is kept to the single `no such host` signature (the Go
/// resolver's permanent NXDOMAIN wording that both helm and kubectl surface);
/// broader DNS wordings such as `temporary failure in name resolution` name a
/// DNS-SERVER problem, which really is transient, so they stay out. `no route
/// to host` is a routing/connectivity failure, not name resolution, and is
/// deliberately not matched by the override.
pub(super) fn is_connectivity_failure(stderr: &str) -> bool {
    let lower = stderr.to_lowercase();
    const PERMANENT_RESOLUTION: &[&str] = &["no such host"];
    if PERMANENT_RESOLUTION
        .iter()
        .any(|marker| lower.contains(marker))
    {
        return false;
    }
    const MARKERS: &[&str] = &[
        "connection refused",
        "tls handshake",
        "no route to host",
        "i/o timeout",
        "network is unreachable",
        "could not connect",
        "dial tcp",
        "connection reset",
        "context deadline exceeded",
        // kubectl's own refusal wording, added when a kubectl call site started
        // classifying with this (#1351). client-go prints "The connection to
        // the server <host> was refused - did you specify the right host or
        // port?", which carries none of the Go-client signatures above: the
        // words are separated, so the literal "connection refused" never
        // appears. Without this marker every unreachable-apiserver kubectl read
        // classified as a permanent Failure. Kept to that one phrasing, which
        // client-go emits only for a refused connection.
        "connection to the server",
    ];
    MARKERS.iter().any(|marker| lower.contains(marker))
}

/// A usage-block header, e.g. docker's `Usage:  docker [OPTIONS] COMMAND ...`.
/// Matched on the `usage:` prefix only: a diagnosis line that happens to talk
/// about usage (`usage limit exceeded`) never starts with the colon form, while
/// every CLI that renders help on a bad invocation does.
///
/// Checked over bytes rather than `&str` slicing: a fixed byte index is not
/// guaranteed to fall on a char boundary, which panicked on third-party
/// stderr containing multi-byte characters (#1251).
fn is_usage_header(line: &str) -> bool {
    line.as_bytes()
        .get(..6)
        .is_some_and(|p| p.eq_ignore_ascii_case(b"usage:"))
}

/// A trailing help pointer a CLI appends instead of, or after, a usage block --
/// docker's `Run 'docker --help' for more information`, kubectl's
/// `See 'kubectl get --help' for usage.`. Matched on SHAPE (a `Run '`/`See '`
/// opener that mentions `--help`), not on a tool name, so this does not need a
/// new marker per tool.
fn is_help_pointer(line: &str) -> bool {
    let lower = line.to_ascii_lowercase();
    let opens = ["run '", "run \"", "see '", "see \""]
        .iter()
        .any(|opener| lower.starts_with(opener));
    (opens && lower.contains("--help")) || lower.starts_with("use --debug flag")
}

/// One-line reason drawn from a captured stderr: the last non-empty trimmed
/// line that is part of the DIAGNOSIS, or a short default when the stderr is
/// empty. The single implementation behind both a failing teardown's Display
/// message and the `run_step` failure line, so neither drops the stderr to
/// `--debug` plumbing and the two cannot drift apart.
///
/// Last-non-empty is the base rule because `helm` and `kubectl` print warnings
/// BEFORE their `Error:` line, so the tail is where their diagnosis lives. What
/// #1230 fixed is that a CLI rejecting its own invocation inverts that: the
/// diagnosis comes first and a usage block comes last, so the raw base rule
/// surfaced `Run 'docker --help' for more information` and threw away
/// `unknown flag: --profile`. Trailing help text is therefore cut before the
/// base rule is applied.
///
/// Safety property: a stderr that is ONLY help text has no diagnosis to
/// recover, so the cut falls back to the base rule's answer rather than to an
/// empty string. This can improve the surfaced reason, never blank it.
pub(crate) fn failure_reason(stderr: &str) -> &str {
    let lines: Vec<&str> = stderr.lines().map(str::trim).collect();
    let base = lines.iter().rev().find(|l| !l.is_empty()).copied();
    // Everything from the last usage header on is the tool's own help text.
    let diagnosis_end = lines
        .iter()
        .rposition(|l| is_usage_header(l))
        .unwrap_or(lines.len());
    lines[..diagnosis_end]
        .iter()
        .rev()
        .find(|l| !l.is_empty() && !is_help_pointer(l))
        .copied()
        .or(base)
        .unwrap_or("command failed")
}

/// Pure decision (#767, #768): turn the two teardown-step outcomes plus their
/// stderr into the `cluster down` result. An empty remainder is success.
/// Otherwise it is a fail-forward error carrying the exact resume command in
/// BOTH the human Display message (P1: `main` renders Display and drops the
/// fix) and the `fix` (for `--json`). The exit class is Transient (exit 3, safe
/// to retry) IFF every outstanding failed step's stderr is a connectivity
/// failure; any permanent outstanding failure makes it a plain Failure (exit 1,
/// P2). #768: a `SweepOutcome::NoMatch` (the label selector matched nothing,
/// e.g. a pre-existing namespace #707 never stamped) is a distinct case from
/// `Removed` -- it must never be worded as having swept/removed compute, since
/// nothing was actually deleted.
fn teardown_result(
    helm: HelmOutcome,
    hooks: HookOutcome,
    sweep: SweepOutcome,
    helm_err: &str,
    hook_err: &str,
    sweep_err: &str,
    o: &CommonOpts,
) -> anyhow::Result<ClusterDownOutput> {
    let remaining = outstanding_steps(helm, hooks, sweep);
    if remaining.is_empty() {
        return Ok(ClusterDownOutput::Down {
            release_was_absent: matches!(helm, HelmOutcome::Absent),
        });
    }
    let cmd = resume_command(&remaining, o);

    // Transient only when every OUTSTANDING failed step is a connectivity failure;
    // a non-failed step never blocks retryability, a permanent failed step always
    // does.
    let helm_retryable = !matches!(helm, HelmOutcome::Failed) || is_connectivity_failure(helm_err);
    let hook_retryable = !matches!(hooks, HookOutcome::Failed) || is_connectivity_failure(hook_err);
    let sweep_retryable =
        !matches!(sweep, SweepOutcome::Failed) || is_connectivity_failure(sweep_err);
    let transient = helm_retryable && hook_retryable && sweep_retryable;

    // The one-line reason drawn from the failed step that DETERMINES the class,
    // composed into the message so the human Display (P1) names WHY teardown
    // failed. On a non-transient result at least one failed step is permanent,
    // and that is the actionable one the operator must fix, so it wins over a
    // merely transient sibling (helm preferred when both are permanent). On a
    // transient result every failed step is connectivity, so prefer helm.
    let reason = if transient {
        if matches!(helm, HelmOutcome::Failed) {
            failure_reason(helm_err)
        } else if matches!(hooks, HookOutcome::Failed) {
            failure_reason(hook_err)
        } else {
            failure_reason(sweep_err)
        }
    } else if !helm_retryable {
        failure_reason(helm_err)
    } else if !hook_retryable {
        failure_reason(hook_err)
    } else {
        failure_reason(sweep_err)
    };

    let message = if matches!(helm, HelmOutcome::Failed)
        && !matches!(hooks, HookOutcome::Failed)
        && matches!(sweep, SweepOutcome::Removed)
    {
        // Sweep succeeded (compute stopped); only the stale helm record remains.
        format!(
            "helm uninstall failed ({reason}) but the run-created namespaces were swept; the release record remains. Resume with: {cmd}"
        )
    } else if matches!(helm, HelmOutcome::Failed)
        && !matches!(hooks, HookOutcome::Failed)
        && matches!(sweep, SweepOutcome::NoMatch)
    {
        // #768: the sweep's label selector matched nothing -- this release never
        // created (or was installed into a pre-existing) namespace, so nothing
        // was actually removed. This is NOT the swept case above: do not claim
        // compute was stopped, since it may still be running.
        format!(
            "helm uninstall failed ({reason}); no run-created namespaces matched the sweep, so no compute was stopped (this release may be running in a pre-existing namespace); the release record remains. Resume with: {cmd}"
        )
    } else if transient {
        format!(
            "cluster down could not complete; the API server is unreachable. Resume with: {cmd}"
        )
    } else {
        format!(
            "cluster down could not complete; teardown did not finish ({reason}). Resume with: {cmd}"
        )
    };

    let err = if transient {
        crate::exit::CliError::transient(message).with_fix(cmd)
    } else {
        crate::exit::CliError::failure(message).with_fix(cmd)
    };
    Err(err.into())
}

/// True only when the namespace sweep itself failed and at least one owned
/// namespace is still present. A successful sweep, including a zero-match
/// sweep, is not a wait expiry.
pub(super) fn owned_namespace_wait_expired(sweep_ok: bool, remaining: usize) -> bool {
    !sweep_ok && remaining > 0
}

/// kubectl's own delete wait expired. This is not an immediate RBAC or
/// validation failure, and it is not the connectivity marker `i/o timeout`.
pub(super) fn sweep_wait_expired(stderr: &str) -> bool {
    stderr.to_ascii_lowercase().contains("timed out waiting")
}

fn step_is_permanent(outcome_failed: bool, stderr: &str) -> bool {
    outcome_failed && !is_connectivity_failure(stderr)
}

/// One owned namespace still present after the bounded sweep wait.
pub(super) struct OwnedNamespaceWait {
    pub name: String,
    pub phase: String,
    pub conditions: String,
    pub objects: String,
    /// True only when this namespace is Terminating, no condition status is
    /// True, the inventory was readable, and every remaining object is one
    /// the namespace controller removes itself.
    controller_owned: bool,
}

/// Operator text for a sweep wait that expired. Names each remaining namespace.
/// It does not say that any finalizer was cleared.
pub(super) fn format_owned_namespace_wait(rows: &[OwnedNamespaceWait], resume: &str) -> String {
    format_owned_namespace_wait_after(rows, resume, OWNED_NAMESPACE_SWEEP_TIMEOUT)
}

fn format_owned_namespace_wait_after(
    rows: &[OwnedNamespaceWait],
    resume: &str,
    waited: &str,
) -> String {
    let listed = rows
        .iter()
        .map(|row| {
            format!(
                "namespace {} phase {} conditions {}; remaining objects: {}",
                row.name, row.phase, row.conditions, row.objects
            )
        })
        .collect::<Vec<_>>()
        .join("; ");
    format!(
        "owned namespace sweep waited {waited} and these namespaces are still present: {listed}. Resume with: {resume}"
    )
}

/// Production extension cadence and deadline. The deadline starts before the
/// first post-timeout read and bounds every diagnosis subprocess, every later
/// namespace-list poll, and the bounded process-group reap. Reported copy stays
/// `300s` and `600s` even when a test injects a shorter pair.
const OWNED_NAMESPACE_EXTENSION_INTERVAL: std::time::Duration = std::time::Duration::from_secs(5);
const OWNED_NAMESPACE_EXTENSION_DEADLINE: std::time::Duration = std::time::Duration::from_secs(300);
const OWNED_NAMESPACE_EXTENDED_WAIT: &str = "600s";
/// Reap budget reserved inside the post-timeout deadline. A timed-out child is
/// group-killed and then waited on only until this budget, or until the
/// deadline, whichever is sooner.
const POST_TIMEOUT_REAP: std::time::Duration = std::time::Duration::from_millis(250);

/// Test-only timing overrides. Integration tests keep the public `DownOpts`
/// shape and set these under `ENV_LOCK`, so reversing the product still
/// compiles and fails on the sweep outcome. Release builds ignore them and
/// cannot be stretched past the production deadline.
const EXTENSION_INTERVAL_ENV: &str = "CURIE_NAMESPACE_SWEEP_EXTENSION_INTERVAL_MS";
const EXTENSION_DEADLINE_ENV: &str = "CURIE_NAMESPACE_SWEEP_EXTENSION_DEADLINE_MS";

fn extension_bounds() -> (std::time::Duration, std::time::Duration) {
    if !cfg!(debug_assertions) {
        return (
            OWNED_NAMESPACE_EXTENSION_INTERVAL,
            OWNED_NAMESPACE_EXTENSION_DEADLINE,
        );
    }
    let interval_ms = std::env::var(EXTENSION_INTERVAL_ENV)
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(5_000)
        .clamp(1, 5_000);
    let deadline_ms = std::env::var(EXTENSION_DEADLINE_ENV)
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(300_000)
        .clamp(1, 300_000);
    (
        std::time::Duration::from_millis(interval_ms),
        std::time::Duration::from_millis(deadline_ms),
    )
}

/// True for the residue the namespace controller removes on its own.
///
/// `conditions` is the diagnosis rendering (`Type=Status` joined by commas),
/// or `none` when the namespace has no deletion conditions. A condition status
/// other than `False` or `Unknown`, any other kind, a ConfigMap other than
/// `kube-root-ca.crt`, a phase other than `Terminating`, or an unreadable
/// inventory refuses the extension. An empty object list qualifies.
pub(super) fn controller_owned_residue_only(
    phase: &str,
    conditions: &str,
    objects: &[(&str, &str)],
    inventory_readable: bool,
) -> bool {
    if !inventory_readable || phase != "Terminating" || !extension_conditions_clear(conditions) {
        return false;
    }
    objects.iter().all(|(kind, name)| match *kind {
        "Event" | "Endpoints" | "EndpointSlice" => true,
        "ConfigMap" => *name == "kube-root-ca.crt",
        _ => false,
    })
}

/// Kubernetes condition statuses are `True`, `False`, and `Unknown`. Only the
/// latter two leave the extension eligible. `none` means the array was empty.
fn extension_conditions_clear(conditions: &str) -> bool {
    if conditions.is_empty() || conditions == "none" {
        return true;
    }
    conditions.split(',').all(|part| {
        matches!(
            part.trim().rsplit_once('=').map(|(_, status)| status),
            Some("False") | Some("Unknown")
        )
    })
}

fn owned_namespace_list_cmd(o: &CommonOpts) -> OpsCommand {
    OpsCommand::new(
        "kubectl",
        vec![
            plain("get"),
            plain("namespace"),
            plain("-l"),
            plain(format!(
                "curietech.ai/created-by={},curietech.ai/created-in={}",
                o.release, o.namespace
            )),
            plain("-o"),
            plain("json"),
        ],
    )
}

fn format_namespace_conditions(item: &serde_json::Value) -> Result<String> {
    let Some(conditions) = item.pointer("/status/conditions") else {
        bail!("owned namespace is missing deletion conditions");
    };
    if conditions.is_null() {
        bail!("owned namespace is missing deletion conditions");
    }
    let Some(conditions) = conditions.as_array() else {
        bail!("owned namespace deletion conditions are not an array");
    };
    if conditions.is_empty() {
        return Ok("none".to_string());
    }
    let mut parts = Vec::with_capacity(conditions.len());
    for condition in conditions {
        if !condition.is_object() {
            bail!("owned namespace condition is not an object");
        }
        let type_name = condition
            .get("type")
            .and_then(serde_json::Value::as_str)
            .filter(|type_name| !type_name.is_empty())
            .context("owned namespace condition is missing a type")?;
        let status = condition
            .get("status")
            .and_then(serde_json::Value::as_str)
            .context("owned namespace condition is missing a status")?;
        if !matches!(status, "True" | "False" | "Unknown") {
            bail!("owned namespace condition status is not True, False, or Unknown");
        }
        parts.push(format!("{type_name}={status}"));
    }
    Ok(parts.join(", "))
}

/// A metav1 List. `kubectl -o json` uses `apiVersion: v1` and `kind: List`
/// for every resource, including custom groups. Items must be objects.
/// The callback borrows the items in place. Callers do not clone the array.
fn with_kubernetes_list_items<T>(
    output: &str,
    what: &str,
    body: impl FnOnce(&[serde_json::Value]) -> Result<T>,
) -> Result<T> {
    let document: serde_json::Value =
        serde_json::from_str(output).with_context(|| format!("parsing {what}"))?;
    if !document.is_object() {
        bail!("{what} is not a JSON object");
    }
    if document
        .get("apiVersion")
        .and_then(serde_json::Value::as_str)
        != Some("v1")
    {
        bail!("{what} is not a v1 List");
    }
    if document.get("kind").and_then(serde_json::Value::as_str) != Some("List") {
        bail!("{what} is not a kind List");
    }
    let Some(items) = document.get("items").and_then(serde_json::Value::as_array) else {
        bail!("{what} has no items array");
    };
    if items.iter().any(|item| !item.is_object()) {
        bail!("{what} contains an item that is not an object");
    }
    body(items)
}

fn namespace_item_name(item: &serde_json::Value, what: &str) -> Result<String> {
    if item.get("apiVersion").and_then(serde_json::Value::as_str) != Some("v1")
        || item.get("kind").and_then(serde_json::Value::as_str) != Some("Namespace")
    {
        bail!("{what} contains an item that is not a v1 Namespace");
    }
    item.pointer("/metadata/name")
        .and_then(serde_json::Value::as_str)
        .filter(|name| !name.is_empty())
        .map(str::to_string)
        .with_context(|| format!("{what} contains a Namespace without a name"))
}

struct OwnedNamespaceSnapshot {
    name: String,
    phase: String,
    conditions: String,
}

/// Admission view of one owned-namespace list. Phase and deletion conditions
/// are required here. A later poll does not use this parser.
fn parse_owned_namespace_list(output: &str) -> Result<Vec<OwnedNamespaceSnapshot>> {
    with_kubernetes_list_items(output, "the owned namespace list", |items| {
        let mut rows = Vec::new();
        for item in items {
            let name = namespace_item_name(item, "the owned namespace list")?;
            if rows
                .iter()
                .any(|row: &OwnedNamespaceSnapshot| row.name == name)
            {
                bail!("the owned namespace list repeats {name}");
            }
            let phase = item
                .pointer("/status/phase")
                .and_then(serde_json::Value::as_str)
                .filter(|phase| !phase.is_empty())
                .context("owned namespace list contains a Namespace without a phase")?
                .to_string();
            rows.push(OwnedNamespaceSnapshot {
                name,
                phase,
                conditions: format_namespace_conditions(item)?,
            });
        }
        Ok(rows)
    })
}

/// Poll view of the same list. Membership is the Namespace name. Phase and
/// deletion conditions are ignored, so a later status change still updates the
/// set a failed read must not replace.
fn parse_owned_namespace_membership(output: &str) -> Result<Vec<String>> {
    with_kubernetes_list_items(output, "the owned namespace list", |items| {
        let mut names = Vec::new();
        for item in items {
            let name = namespace_item_name(item, "the owned namespace list")?;
            if names.iter().any(|seen| seen == &name) {
                bail!("the owned namespace list repeats {name}");
            }
            names.push(name);
        }
        Ok(names)
    })
}

/// Objects in one namespace. Built-in residue must carry the documented
/// apiVersion and kind. Every item must live in `namespace`. A custom resource
/// is returned as itself so the caller can refuse it. This does not decide
/// whether the object is controller residue.
fn parse_namespace_inventory(
    output: &str,
    namespace: &str,
    resource: &str,
) -> Result<Vec<(String, String)>> {
    with_kubernetes_list_items(output, "namespace object inventory", |items| {
        let expected = built_in_controller_identity(resource);
        let mut found = Vec::new();
        for item in items {
            let api_version = item
                .get("apiVersion")
                .and_then(serde_json::Value::as_str)
                .filter(|api_version| !api_version.is_empty())
                .context("namespace object inventory contains an object without an apiVersion")?;
            let kind = item
                .get("kind")
                .and_then(serde_json::Value::as_str)
                .filter(|kind| !kind.is_empty())
                .context("namespace object inventory contains an object without a kind")?;
            let name = item
                .pointer("/metadata/name")
                .and_then(serde_json::Value::as_str)
                .filter(|name| !name.is_empty())
                .context("namespace object inventory contains an object without a name")?;
            let item_namespace = item
                .pointer("/metadata/namespace")
                .and_then(serde_json::Value::as_str)
                .filter(|item_namespace| !item_namespace.is_empty())
                .context("namespace object inventory contains an object without a namespace")?;
            if item_namespace != namespace {
                bail!(
                "namespace object inventory contains an object from namespace {item_namespace}, not {namespace}"
            );
            }
            if let Some((expected_version, expected_kind)) = expected {
                if api_version != expected_version || kind != expected_kind {
                    bail!(
                    "namespace object inventory contains {resource} item {kind} {api_version}, not {expected_kind} {expected_version}"
                );
                }
            }
            found.push((kind.to_string(), name.to_string()));
        }
        Ok(found)
    })
}

/// Documented built-in identity for residue the namespace controller removes
/// itself: `(apiVersion, kind)`. `kubectl api-resources -o name` prints
/// `plural` for the core group and `plural.group` otherwise. A custom group,
/// including one whose kind string is Event or ConfigMap, is not in this set.
fn built_in_controller_identity(resource: &str) -> Option<(&'static str, &'static str)> {
    match resource {
        "events" => Some(("v1", "Event")),
        "events.events.k8s.io" => Some(("events.k8s.io/v1", "Event")),
        "endpoints" => Some(("v1", "Endpoints")),
        "endpointslices" | "endpointslices.discovery.k8s.io" => {
            Some(("discovery.k8s.io/v1", "EndpointSlice"))
        }
        "configmaps" => Some(("v1", "ConfigMap")),
        _ => None,
    }
}

fn parse_namespaced_resources(output: &str) -> Result<Vec<String>> {
    let mut resources = Vec::new();
    for line in output.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        if !line
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '.' || ch == '-' || ch == '_')
        {
            bail!("namespaced API discovery returned an unreadable resource name");
        }
        if resources.iter().any(|seen| seen == line) {
            continue;
        }
        resources.push(line.to_string());
    }
    if resources.is_empty() {
        bail!("namespaced API discovery returned no resources");
    }
    Ok(resources)
}

fn format_remaining_objects(grouped: std::collections::BTreeMap<String, Vec<String>>) -> String {
    if grouped.is_empty() {
        return "none".to_string();
    }
    grouped
        .into_iter()
        .map(|(kind, mut names)| {
            names.sort();
            format!("{kind} ({}): {}", names.len(), names.join(", "))
        })
        .collect::<Vec<_>>()
        .join("; ")
}

enum Diagnosis {
    Ready(Vec<OwnedNamespaceWait>),
    Unreadable { rows: Vec<OwnedNamespaceWait> },
}

enum AdmittedPoll {
    Removed { waited: std::time::Duration },
    Expired { rows: Vec<OwnedNamespaceWait> },
}

/// The shared post-timeout deadline is open only before `deadline`. An equal
/// instant has already expired, so evidence that arrives on that boundary is
/// late.
fn post_timeout_open(now: tokio::time::Instant, deadline: tokio::time::Instant) -> bool {
    now < deadline
}

/// Admission's acceptance point. A `Ready` diagnosis that is late becomes
/// unreadable, so an empty list cannot finish the sweep and a qualifying list
/// cannot start the extension. Rows already accepted stay available for the
/// 300s refusal. They are not a new success observation.
fn finish_diagnosis(
    diagnosis: Diagnosis,
    now: tokio::time::Instant,
    deadline: tokio::time::Instant,
) -> Diagnosis {
    if post_timeout_open(now, deadline) {
        return diagnosis;
    }
    match diagnosis {
        Diagnosis::Ready(rows) => Diagnosis::Unreadable { rows },
        unreadable => unreadable,
    }
}

/// What one poll does with a parsed membership. `None` is a failed read.
enum PollStep {
    Removed { waited: std::time::Duration },
    Expired { rows: Vec<OwnedNamespaceWait> },
    Continue { rows: Vec<OwnedNamespaceWait> },
}

/// Poll acceptance. A membership that is late, including a parsed empty list,
/// does not succeed and does not replace the last in-deadline set.
fn accept_poll_membership(
    previous: Vec<OwnedNamespaceWait>,
    membership: Option<Vec<String>>,
    now: tokio::time::Instant,
    deadline: tokio::time::Instant,
    started: tokio::time::Instant,
) -> PollStep {
    if !post_timeout_open(now, deadline) {
        return PollStep::Expired { rows: previous };
    }
    match membership {
        Some(names) if names.is_empty() => PollStep::Removed {
            waited: started.elapsed(),
        },
        Some(names) => PollStep::Continue {
            rows: merge_observed_namespaces(&previous, &names),
        },
        None => PollStep::Continue { rows: previous },
    }
}

fn unreadable_namespace(namespace: OwnedNamespaceSnapshot, objects: &str) -> OwnedNamespaceWait {
    OwnedNamespaceWait {
        name: namespace.name,
        phase: namespace.phase,
        conditions: namespace.conditions,
        objects: objects.to_string(),
        controller_owned: false,
    }
}

/// The process group created for one post-timeout read. The numeric id stays
/// armed only until this read signals the group or reaps the leader. Signaling
/// after the leader is reaped can hit a recycled pid, including when
/// `wait_with_output` would already have reaped the leader while a descendant
/// still held a pipe.
struct OwnedProcessGroup {
    pid: Option<u32>,
    armed: bool,
}

impl OwnedProcessGroup {
    fn arm(pid: Option<u32>) -> Self {
        Self { pid, armed: true }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }

    fn signal(&mut self) {
        if !self.armed {
            return;
        }
        self.armed = false;
        #[cfg(unix)]
        if let Some(pgid) = self.pid.and_then(|pid| i32::try_from(pid).ok()) {
            // SAFETY: `pgid` is the leader of the group created for this read
            // with `process_group(0)`, and that leader has not been reaped, so
            // the id is still this group.
            unsafe { libc::kill(-pgid, libc::SIGKILL) };
        }
    }
}

impl Drop for OwnedProcessGroup {
    fn drop(&mut self) {
        self.signal();
    }
}

async fn reap_post_timeout_child(
    child: &mut tokio::process::Child,
    deadline: tokio::time::Instant,
) {
    match tokio::time::timeout_at(deadline, child.wait()).await {
        Ok(Ok(_status)) => {}
        Ok(Err(_error)) => {}
        Err(_elapsed) => {}
    }
}

fn post_timeout_elapsed(what: &str) -> anyhow::Error {
    anyhow::anyhow!("{what} timed out during the post-timeout namespace sweep")
}

/// One post-timeout kubectl read. The child gets its own process group so a
/// timeout can stop the credential plugin it spawned. Pipes are read without
/// reaping the leader, and the group is signaled only while that leader is
/// still unreaped. The same `child_deadline` is checked after spawn, again
/// before a result is decoded, and again after UTF-8 conversion. A converted
/// result that crossed that deadline is not returned. The kill and reap finish
/// by `deadline`. This is not the shared `run_capture` path.
async fn run_post_timeout_read(
    cmd: &OpsCommand,
    deadline: tokio::time::Instant,
    what: &str,
) -> Result<(bool, String, String)> {
    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
    if remaining <= POST_TIMEOUT_REAP {
        return Err(post_timeout_elapsed(what));
    }
    let child_deadline = deadline - POST_TIMEOUT_REAP;
    let (cmd, _secret_files) = cmd.materialize_secret_files()?;
    let mut command = cmd.tokio_command();
    command
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        // kubectl runs exec credential plugins, which may spawn descendants.
        // Give this read its own group so a timeout can stop all of it.
        command.as_std_mut().process_group(0);
    }
    let mut child = command
        .spawn()
        .map_err(|error| command_io_error(&cmd.program, error))
        .with_context(|| format!("running {what} after the namespace sweep timeout"))?;
    let mut group = OwnedProcessGroup::arm(child.id());
    if tokio::time::Instant::now() >= child_deadline {
        group.signal();
        reap_post_timeout_child(&mut child, deadline).await;
        return Err(post_timeout_elapsed(what));
    }
    let stdout = child.stdout.take();
    let stderr = child.stderr.take();
    if stdout.is_none() || stderr.is_none() {
        group.signal();
        reap_post_timeout_child(&mut child, deadline).await;
        bail!("running {what} after the namespace sweep timeout: output pipes were not available");
    }
    let read = async move {
        let mut out = Vec::new();
        let mut err = Vec::new();
        let mut stdout = stdout.expect("stdout pipe checked");
        let mut stderr = stderr.expect("stderr pipe checked");
        let out_read = tokio::io::AsyncReadExt::read_to_end(&mut stdout, &mut out);
        let err_read = tokio::io::AsyncReadExt::read_to_end(&mut stderr, &mut err);
        let (out_result, err_result) = tokio::join!(out_read, err_read);
        out_result?;
        err_result?;
        Ok::<_, std::io::Error>((out, err))
    };
    tokio::pin!(read);
    match tokio::time::timeout_at(child_deadline, &mut read).await {
        Ok(Ok((stdout, stderr))) => {
            if tokio::time::Instant::now() >= child_deadline {
                group.signal();
                reap_post_timeout_child(&mut child, deadline).await;
                return Err(post_timeout_elapsed(what));
            }
            let status = match tokio::time::timeout_at(child_deadline, child.wait()).await {
                Ok(Ok(status)) => {
                    group.disarm();
                    status
                }
                Ok(Err(error)) => {
                    group.signal();
                    reap_post_timeout_child(&mut child, deadline).await;
                    return Err(error).with_context(|| {
                        format!("running {what} after the namespace sweep timeout")
                    });
                }
                Err(_elapsed) => {
                    group.signal();
                    reap_post_timeout_child(&mut child, deadline).await;
                    return Err(post_timeout_elapsed(what));
                }
            };
            if tokio::time::Instant::now() >= child_deadline {
                return Err(post_timeout_elapsed(what));
            }
            let stdout = String::from_utf8_lossy(&stdout).into_owned();
            let stderr = String::from_utf8_lossy(&stderr).into_owned();
            // Decoding is part of the read. A result that crossed the child
            // deadline while being converted is not consumed.
            if tokio::time::Instant::now() >= child_deadline {
                return Err(post_timeout_elapsed(what));
            }
            Ok((status.success(), stdout, stderr))
        }
        Ok(Err(error)) => {
            group.signal();
            reap_post_timeout_child(&mut child, deadline).await;
            Err(error).with_context(|| format!("reading {what} after the namespace sweep timeout"))
        }
        Err(_elapsed) => {
            // The leader may already be a zombie while a descendant holds the
            // pipe. Signal before either is reaped, then finish the reads.
            group.signal();
            match tokio::time::timeout_at(deadline, &mut read).await {
                Ok(Ok(_bytes)) => {}
                Ok(Err(_error)) => {}
                Err(_still_open) => {}
            }
            reap_post_timeout_child(&mut child, deadline).await;
            Err(post_timeout_elapsed(what))
        }
    }
}

fn namespace_wait_row(
    namespace: OwnedNamespaceSnapshot,
    grouped: std::collections::BTreeMap<String, Vec<String>>,
    object_pairs: &[(&str, &str)],
    failures: &[String],
    foreign_residue: bool,
) -> OwnedNamespaceWait {
    let inventory_readable = failures.is_empty();
    // One classification. A custom resource is refused here, before the
    // kind/name helper, so an Event-shaped custom object is not classified twice.
    let controller_owned = !foreign_residue
        && controller_owned_residue_only(
            &namespace.phase,
            &namespace.conditions,
            object_pairs,
            inventory_readable,
        );
    let mut objects = format_remaining_objects(grouped);
    if !failures.is_empty() {
        if objects == "none" {
            objects = failures.join("; ");
        } else {
            objects.push_str("; ");
            objects.push_str(&failures.join("; "));
        }
    }
    OwnedNamespaceWait {
        name: namespace.name,
        phase: namespace.phase,
        conditions: namespace.conditions,
        objects,
        controller_owned,
    }
}

/// One admission pass: the ownership-scoped namespace list, namespaced
/// discovery, and every discovered object list. A missing field, a custom
/// resource that still has objects, or any unreadable list refuses admission.
/// An empty namespace list is ready and empty. Never finalizes or force-deletes.
async fn diagnose_owned_namespace_wait(
    o: &CommonOpts,
    deadline: tokio::time::Instant,
) -> Diagnosis {
    let listed = match run_post_timeout_read(
        &owned_namespace_list_cmd(o),
        deadline,
        "kubectl get namespace",
    )
    .await
    {
        Ok((true, output, _)) => output,
        _ => return Diagnosis::Unreadable { rows: Vec::new() },
    };
    let namespaces = match parse_owned_namespace_list(&listed) {
        Ok(namespaces) if post_timeout_open(tokio::time::Instant::now(), deadline) => namespaces,
        Ok(_) | Err(_) => return Diagnosis::Unreadable { rows: Vec::new() },
    };
    if namespaces.is_empty() {
        return finish_diagnosis(
            Diagnosis::Ready(Vec::new()),
            tokio::time::Instant::now(),
            deadline,
        );
    }
    let discovered = match run_post_timeout_read(
        &super::namespaced_resources_cmd(),
        deadline,
        "kubectl api-resources",
    )
    .await
    {
        Ok((true, discovered, _)) => discovered,
        _ => {
            return Diagnosis::Unreadable {
                rows: namespaces
                    .into_iter()
                    .map(|namespace| unreadable_namespace(namespace, "inventory unreadable"))
                    .collect(),
            };
        }
    };
    let resources = match parse_namespaced_resources(&discovered) {
        Ok(resources) if post_timeout_open(tokio::time::Instant::now(), deadline) => resources,
        Ok(_) | Err(_) => {
            return Diagnosis::Unreadable {
                rows: namespaces
                    .into_iter()
                    .map(|namespace| unreadable_namespace(namespace, "inventory unreadable"))
                    .collect(),
            };
        }
    };
    let mut rows = Vec::with_capacity(namespaces.len());
    let mut readable = true;
    for namespace in namespaces {
        if tokio::time::Instant::now() >= deadline {
            readable = false;
            rows.push(unreadable_namespace(namespace, "inventory unreadable"));
            continue;
        }
        let mut grouped: std::collections::BTreeMap<String, Vec<String>> =
            std::collections::BTreeMap::new();
        let mut object_refs: Vec<(String, String)> = Vec::new();
        let mut failures = Vec::new();
        let mut foreign_residue = false;
        for resource in &resources {
            if tokio::time::Instant::now() >= deadline {
                failures.push("inventory unreadable".to_string());
                break;
            }
            let captured = run_post_timeout_read(
                &super::namespace_inventory_cmd(&namespace.name, resource),
                deadline,
                "kubectl get",
            )
            .await;
            let inventory = match captured {
                Ok((true, inventory, _)) => inventory,
                _ => {
                    failures.push(format!("{resource}: list unreadable"));
                    continue;
                }
            };
            match parse_namespace_inventory(&inventory, &namespace.name, resource) {
                Ok(items) if post_timeout_open(tokio::time::Instant::now(), deadline) => {
                    if built_in_controller_identity(resource).is_none() && !items.is_empty() {
                        foreign_residue = true;
                    }
                    for (kind, name) in items {
                        grouped.entry(kind.clone()).or_default().push(name.clone());
                        object_refs.push((kind, name));
                    }
                }
                Ok(_) => {
                    failures.push("inventory unreadable".to_string());
                    break;
                }
                Err(_) => failures.push(format!("{resource}: list unreadable")),
            }
        }
        if !failures.is_empty() {
            readable = false;
        }
        let object_pairs: Vec<(&str, &str)> = object_refs
            .iter()
            .map(|(kind, name)| (kind.as_str(), name.as_str()))
            .collect();
        rows.push(namespace_wait_row(
            namespace,
            grouped,
            &object_pairs,
            &failures,
            foreign_residue,
        ));
    }
    finish_diagnosis(
        if readable {
            Diagnosis::Ready(rows)
        } else {
            Diagnosis::Unreadable { rows }
        },
        tokio::time::Instant::now(),
        deadline,
    )
}

async fn read_owned_namespace_membership(
    o: &CommonOpts,
    deadline: tokio::time::Instant,
) -> Result<Vec<String>> {
    let (ok, output, err) = run_post_timeout_read(
        &owned_namespace_list_cmd(o),
        deadline,
        "kubectl get namespace",
    )
    .await?;
    if !ok {
        bail!(
            "could not list owned namespaces after the sweep wait: {}",
            failure_reason(&err)
        );
    }
    parse_owned_namespace_membership(&output)
}

fn merge_observed_namespaces(
    previous: &[OwnedNamespaceWait],
    names: &[String],
) -> Vec<OwnedNamespaceWait> {
    names
        .iter()
        .map(|name| {
            if let Some(row) = previous.iter().find(|row| &row.name == name) {
                return OwnedNamespaceWait {
                    name: row.name.clone(),
                    phase: row.phase.clone(),
                    conditions: row.conditions.clone(),
                    objects: row.objects.clone(),
                    controller_owned: true,
                };
            }
            OwnedNamespaceWait {
                name: name.clone(),
                phase: "unreadable".to_string(),
                conditions: "unreadable".to_string(),
                objects: "inventory unreadable".to_string(),
                controller_owned: true,
            }
        })
        .collect()
}

/// After admission, poll only the ownership-scoped namespace list. A parsed
/// empty list is the extension's success observation. A failed or unreadable
/// list keeps the last successful set and cannot count as empty.
async fn poll_admitted_namespaces(
    o: &CommonOpts,
    interval: std::time::Duration,
    deadline_at: tokio::time::Instant,
    started: tokio::time::Instant,
    admitted: Vec<OwnedNamespaceWait>,
) -> AdmittedPoll {
    let mut last = admitted;
    loop {
        let remaining = deadline_at.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return AdmittedPoll::Expired { rows: last };
        }
        tokio::time::sleep(interval.min(remaining)).await;
        let remaining = deadline_at.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return AdmittedPoll::Expired { rows: last };
        }
        let membership = read_owned_namespace_membership(o, deadline_at).await.ok();
        // Acceptance is after conversion and parsing. A late list, including a
        // parsed empty one, cannot succeed or replace `last`.
        match accept_poll_membership(
            last,
            membership,
            tokio::time::Instant::now(),
            deadline_at,
            started,
        ) {
            PollStep::Removed { waited } => return AdmittedPoll::Removed { waited },
            PollStep::Expired { rows } => return AdmittedPoll::Expired { rows },
            PollStep::Continue { rows } => last = rows,
        }
    }
}

/// #707 ownership stamp. Returns the single `kubectl label namespace` step that
/// records THIS release as the creator of the target namespace `o.namespace`
/// (callers retarget `o` with `ns_common`, so this is the namespace being
/// labelled, NOT the release's install namespace), but ONLY when `up` actually
/// created it (`namespace_existed == false`); an empty vec when the namespace
/// pre-existed, so a namespace `up` merely adopted is never stamped and
/// therefore never swept by a later `down`. A release-scoped label (not a
/// per-invocation run-id) is what lets a separate `down` invocation match what
/// `up` created. `--overwrite` keeps a re-run idempotent, so an `up` interrupted
/// after create but before stamp fails safe toward retention.
///
/// #1654: the stamp carries TWO labels,
/// `curietech.ai/created-by=<release>` plus
/// `curietech.ai/created-in=<release_namespace>`, written in a single
/// `kubectl label` invocation so the step and checklist accounting is
/// unchanged. `release_namespace` is passed explicitly rather than read off
/// `o.namespace`, which the `ns_common` retarget has already pointed at the
/// namespace being labelled rather than at the install namespace. See
/// `down_commands` for why the PAIR (release name, install namespace) is the
/// identity and why a namespace stamped by an older, single-label CLI is
/// deliberately left unswept.
pub(super) fn ownership_label_commands(
    o: &CommonOpts,
    release_namespace: &str,
    namespace_existed: bool,
) -> Vec<OpsCommand> {
    if namespace_existed {
        return Vec::new();
    }
    vec![OpsCommand::new(
        "kubectl",
        vec![
            plain("label"),
            plain("namespace"),
            plain(&o.namespace),
            plain(format!("curietech.ai/created-by={}", o.release)),
            plain(format!("curietech.ai/created-in={release_namespace}")),
            plain("--overwrite"),
        ],
    )]
}

/// Whether `up` should attempt the ownership stamp for a candidate namespace,
/// given whether it existed BEFORE the install and whether it exists AFTER.
/// A namespace that pre-existed is never stamped (adopted, not created).
/// A namespace that did not exist before AND still does not exist after is
/// also never stamped: `agent-sandbox-system` is chart-conditional (created
/// only when `agentSandbox.controller.deploy` is true), so under
/// `--set agentSandbox.controller.deploy=false` it stays absent through the
/// whole install and `kubectl label namespace <missing>` would fail. Only a
/// namespace this run actually brought into existence gets stamped.
pub(super) fn should_stamp_ownership(existed_before: bool, exists_after: bool) -> bool {
    !existed_before && exists_after
}

/// Re-targets `opts` at namespace `ns` with an explicit `dry_run`, for the two
/// `up()` ownership-stamping call sites (`--dry-run` preview and the post-helm
/// stamp attempt) that otherwise duplicate the same `CommonOpts` construction.
pub(super) fn ns_common(opts: &CommonOpts, ns: &str, dry_run: bool) -> CommonOpts {
    CommonOpts {
        namespace: ns.to_string(),
        release: opts.release.clone(),
        dry_run,
    }
}

/// `kubectl get namespace <ns>`: the pre-existence probe `up` runs before the
/// install so it stamps ownership only on namespaces it creates. `--ignore-not-found`
/// plus JSON output lets a missing namespace be Absent instead of a hard error.
pub(crate) fn namespace_get_cmd(namespace: &str) -> OpsCommand {
    OpsCommand::new(
        "kubectl",
        vec![
            plain("get"),
            plain("namespace"),
            plain(namespace),
            plain("--ignore-not-found"),
            plain("-o"),
            plain("json"),
        ],
    )
}

/// Whether `namespace` already exists on the cluster. Empty stdout after
/// `--ignore-not-found` is absent; a transport error is a real failure.
pub(crate) async fn namespace_exists(namespace: &str) -> Result<bool> {
    let (ok, out, err) = run_capture(&namespace_get_cmd(namespace)).await?;
    if !ok {
        bail!(
            "could not inspect namespace `{namespace}`: {}",
            failure_reason(&err)
        );
    }
    Ok(!out.trim().is_empty())
}

/// Parse the hostname out of a kubeconfig `cluster.server` URL
/// (`https://host:6443` -> `host`). Delegates to the shared parser in
/// `message::split_server_url` so IPv6 and scheme/path handling stay in one place.
pub fn host_from_server_url(server: &str) -> Option<String> {
    crate::message::split_server_url(server).map(|(host, _)| host.to_string())
}

/// Output of `cluster status`: the dry-run plan, or the release/pod/URL summary.
/// `--json` emits one JSON object; the real path formerly printed via
/// `ui.payload`/scattered helpers (all suppressed under `--json`, #485).
#[derive(Debug)]
pub enum ClusterStatusOutput {
    DryRun(crate::ui::DryRunPlan),
    Status(Box<ClusterStatus>),
}

/// The assembled `cluster status` reading. Owns its data so `to_json`/`render`
/// can run after every capture completes.
#[derive(Debug)]
pub struct ClusterStatus {
    pub namespace: String,
    pub revision: String,
    pub release_state: String,
    pub release_found: bool,
    pub release_missing_note: Option<String>,
    pub pods: Vec<PodRow>,
    pub ready: usize,
    pub total: usize,
    pub unhealthy: Vec<String>,
    /// Diagnoses that could not be MADE, kept apart from `unhealthy` so they
    /// never reach the exit code.
    pub warnings: Vec<String>,
    pub pods_listed: bool,
    pub urls: Vec<ServiceUrl>,
    pub delivery: crate::completion_outbox::Report,
    pub upgrade: super::upgrade::UpgradeStatusView,
    /// Each recorded forge credential's expiry (#4397), from the computed
    /// values; a warning is also in `warnings`.
    pub credentials: Vec<crate::forge_expiry::ExpiryLine>,
    /// The installation's model auth mode read from the computed release
    /// values by [`factory_model_auth_mode`]; `None` when it cannot be read.
    pub factory_model_auth_mode: Option<String>,
}

/// The installation's model auth mode as the computed release values (`helm
/// get values --all`) show it. `factory.modelAuthMode` when present. A release
/// upgraded with `--reuse-values` from a chart that predates the key lacks it:
/// then a raw `FACTORY_MODEL_AUTH_MODE` literal in the computed `api.extraEnv`
/// or `worker.extraEnv` is what that release runs, and otherwise the chart
/// renders `service`. The raw name matches in any case, as the API reads it.
/// `None` when the computed values are unavailable, when the API's and the
/// worker's retained literals disagree, or when a retained literal is other
/// than `service` or `personal` (a value the services refuse at startup).
pub fn factory_model_auth_mode(computed: Option<&serde_json::Value>) -> Option<String> {
    let computed = computed?;
    if let Some(mode) = computed
        .pointer("/factory/modelAuthMode")
        .and_then(serde_json::Value::as_str)
    {
        return Some(mode.to_string());
    }
    // The API's settings reader ignores case, so a retained entry counts
    // under any case of the name. Each workload contributes its own literal.
    let raw: Vec<Option<&str>> = ["/api/extraEnv", "/worker/extraEnv"]
        .iter()
        .filter_map(|pointer| {
            computed
                .pointer(pointer)?
                .as_array()?
                .iter()
                .find(|entry| {
                    entry
                        .get("name")
                        .and_then(serde_json::Value::as_str)
                        .is_some_and(|name| name.eq_ignore_ascii_case("FACTORY_MODEL_AUTH_MODE"))
                })
                .map(|entry| entry.get("value").and_then(serde_json::Value::as_str))
        })
        .collect();
    match raw.as_slice() {
        [] => Some("service".to_string()),
        // The API and the worker disagree: no single mode runs.
        [first, rest @ ..] if rest.iter().any(|other| other != first) => None,
        [Some(mode @ ("service" | "personal")), ..] => Some((*mode).to_string()),
        _ => None,
    }
}

impl crate::ui::CliOutput for ClusterStatusOutput {
    fn to_json(&self) -> serde_json::Value {
        match self {
            ClusterStatusOutput::DryRun(plan) => plan.to_json(),
            ClusterStatusOutput::Status(s) => {
                let healthy = s.total > 0
                    && s.ready == s.total
                    && s.unhealthy.is_empty()
                    && !s.delivery.degraded;
                serde_json::json!({
                    "namespace": s.namespace,
                    "revision": s.revision,
                    "release_state": s.release_state,
                    "release_found": s.release_found,
                    "pods": {
                        "ready": s.ready,
                        "total": s.total,
                        "unhealthy": s.unhealthy,
                        "rows": s.pods.iter().map(PodRow::to_json).collect::<Vec<_>>(),
                    },
                    "warnings": s.warnings,
                    "urls": s.urls.iter().map(ServiceUrl::to_json).collect::<Vec<_>>(),
                    "delivery": serde_json::to_value(&s.delivery).expect("delivery serializes"),
                    "healthy": healthy,
                    "upgrade": s.upgrade.to_json(),
                    "credentials": serde_json::to_value(&s.credentials).expect("credentials serialize"),
                    "factory_model_auth_mode": s.factory_model_auth_mode,
                })
            }
        }
    }

    fn render(&self, ui: &crate::ui::Ui) {
        match self {
            ClusterStatusOutput::DryRun(plan) => plan.render(ui),
            ClusterStatusOutput::Status(s) => {
                ui.payload(&format!(
                    "curie · namespace {} · revision {} · {}",
                    s.namespace, s.revision, s.release_state
                ));
                if let Some(note) = &s.release_missing_note {
                    ui.note(note);
                }
                render_pod_table(ui, &s.pods);
                if !s.pods_listed {
                    ui.warn(&format!("could not list pods in namespace {}", s.namespace));
                }
                for warning in &s.warnings {
                    ui.warn(warning);
                }
                for url in &s.urls {
                    url.render(ui);
                }
                for line in &s.credentials {
                    ui.payload(&line.status_line());
                }
                ui.payload(&factory_model_auth_mode_line(
                    s.factory_model_auth_mode.as_deref(),
                ));
                ui.payload(&format!(
                    "upgrade {} · phase {} · known-good {}",
                    s.upgrade.status,
                    s.upgrade.phase.as_deref().unwrap_or("idle"),
                    s.upgrade.known_good_version.as_deref().unwrap_or("none")
                ));
                if s.total > 0
                    && s.ready == s.total
                    && s.unhealthy.is_empty()
                    && !s.delivery.degraded
                {
                    ui.success(&format!("healthy ({}/{} pods ready)", s.ready, s.total));
                } else if s.total == 0 {
                    ui.warn("no pods running");
                } else {
                    let mut msg = format!("{}/{} pods ready", s.ready, s.total);
                    if !s.unhealthy.is_empty() {
                        msg.push_str(&format!("; not ready: {}", s.unhealthy.join(", ")));
                    }
                    ui.warn(&msg);
                }
            }
        }
    }
}

/// The human status line for the installation's model auth mode.
pub fn factory_model_auth_mode_line(mode: Option<&str>) -> String {
    format!(
        "factory model auth mode: {}",
        mode.unwrap_or("unknown (not readable from the computed release values)")
    )
}

pub(crate) enum MailVerdict {
    Fine,
    Unknown,
    Unhealthy,
}

pub(crate) fn mail_verdict(report: &crate::mail_channel::Report) -> MailVerdict {
    if !report.known() {
        MailVerdict::Unknown
    } else if !report.healthy() {
        MailVerdict::Unhealthy
    } else {
        MailVerdict::Fine
    }
}

const VALUES_READ_FOR_GATE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(6);

pub(crate) fn mail_probe_is_gated_off(computed: Option<&serde_json::Value>) -> bool {
    computed.is_some_and(|values| {
        !crate::doctor::helm_truthy(
            values
                .get("mailAdapter")
                .and_then(|value| value.get("deploy")),
        )
    })
}

/// The error for a status run that resolved no Kubernetes context and could reach
/// neither Helm nor the pod list (#2864). Without a context the failure says nothing
/// about the release, so it names the missing context and suggests `--context`,
/// never a mutating `cluster up`.
fn unresolved_context_error(
    context_resolved: bool,
    helm_ok: bool,
    pods_listed: bool,
    available: &[String],
) -> Option<crate::exit::CliError> {
    if context_resolved || helm_ok || pods_listed {
        return None;
    }
    let names = if available.is_empty() {
        "(none)".to_string()
    } else {
        available.join(", ")
    };
    Some(
        crate::exit::CliError::failure(
            "no Kubernetes context resolved (the kubeconfig has no current-context) and the cluster could not be reached",
        )
        .with_fix(format!(
            "rerun with an explicit context: `curie cluster --context <name> status`; available contexts: {names}"
        )),
    )
}

pub fn cluster_message_context_error(
    error: anyhow::Error,
    context_resolved: bool,
    available: &[String],
) -> anyhow::Error {
    if !context_resolved && is_connectivity_failure(&format!("{error:#}")) {
        if let Some(diagnosis) = unresolved_context_error(context_resolved, false, false, available)
        {
            let message = diagnosis.message.clone();
            let remedy = diagnosis.fix.clone();
            return crate::exit::operator_context(diagnosis.into(), message, remedy);
        }
    }
    error
}

/// Port-forward readiness budget for the credential health read; matches
/// `message::start_port_forward`'s own readiness deadline.
const HEALTH_PORT_FORWARD_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);
/// Request budget for `GET /forges/credentials/health`.
const HEALTH_REQUEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(20);

/// Overall budget for the whole credential health read: key discovery
/// (kubectl and helm), the port-forward and the request.
const HEALTH_READ_OVERALL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(45);

/// The overall budget. Debug builds only: `CURIE_TEST_HEALTH_READ_DEADLINE_MS`
/// shortens it (never lengthens it) so a test can prove a hung discovery.
fn health_read_overall_timeout() -> std::time::Duration {
    #[cfg(debug_assertions)]
    if let Ok(raw) = std::env::var("CURIE_TEST_HEALTH_READ_DEADLINE_MS") {
        if let Ok(milliseconds) = raw.parse::<u64>() {
            if (1..=HEALTH_READ_OVERALL_TIMEOUT.as_millis() as u64).contains(&milliseconds) {
                return std::time::Duration::from_millis(milliseconds);
            }
        }
    }
    HEALTH_READ_OVERALL_TIMEOUT
}

/// Why the credential health report could not be read. Only the class is ever
/// shown: no error text, URL with a key, or response body reaches output.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HealthReadFailure {
    ApiKey,
    PortForward,
    Timeout,
    Request,
}

impl HealthReadFailure {
    pub(crate) fn describe(self) -> &'static str {
        match self {
            HealthReadFailure::ApiKey => "the release API key could not be discovered",
            HealthReadFailure::PortForward => "the API port-forward did not open",
            HealthReadFailure::Timeout => {
                "the API did not answer GET /forges/credentials/health in time"
            }
            HealthReadFailure::Request => "GET /forges/credentials/health failed",
        }
    }
}

/// Read the API's forge credential health report over a short-lived
/// port-forward (#4630). The discovered key goes only into the `X-API-Key`
/// header; a failure is reported by class alone.
async fn read_forge_credential_health(
    opts: &CommonOpts,
    fullname: &ReleaseFullname,
) -> std::result::Result<crate::api::ForgeCredentialHealthReport, HealthReadFailure> {
    // One deadline over every step. Dropping the future on timeout kills the
    // kubectl/helm children (`kill_on_drop` in run_capture and the port-forward).
    tokio::time::timeout(
        health_read_overall_timeout(),
        read_forge_credential_health_steps(opts, fullname),
    )
    .await
    .map_err(|_| HealthReadFailure::Timeout)?
}

async fn read_forge_credential_health_steps(
    opts: &CommonOpts,
    fullname: &ReleaseFullname,
) -> std::result::Result<crate::api::ForgeCredentialHealthReport, HealthReadFailure> {
    let api_key = discover_api_key(&opts.namespace, &opts.release)
        .await
        .map_err(|_| HealthReadFailure::ApiKey)?;
    let forward = crate::message::port_forward_command(
        &opts.namespace,
        fullname,
        "api",
        0,
        crate::message::API_REMOTE_PORT,
    );
    let (_child, port) = tokio::time::timeout(
        HEALTH_PORT_FORWARD_TIMEOUT + std::time::Duration::from_secs(1),
        crate::message::start_port_forward(&forward, 0, "credential health api"),
    )
    .await
    .map_err(|_| HealthReadFailure::PortForward)?
    .map_err(|_| HealthReadFailure::PortForward)?;
    let client =
        crate::api::ApiClient::with_resolved_key(&format!("http://127.0.0.1:{port}"), &api_key)
            .map_err(|_| HealthReadFailure::Request)?;
    tokio::time::timeout(
        HEALTH_REQUEST_TIMEOUT,
        client.forge_credential_health(HEALTH_REQUEST_TIMEOUT),
    )
    .await
    .map_err(|_| HealthReadFailure::Timeout)?
    .map_err(|error| {
        if error
            .chain()
            .filter_map(|cause| cause.downcast_ref::<reqwest::Error>())
            .any(reqwest::Error::is_timeout)
        {
            HealthReadFailure::Timeout
        } else {
            HealthReadFailure::Request
        }
    })
}

pub async fn status(opts: CommonOpts, context_resolved: bool) -> Result<ClusterStatusOutput> {
    if opts.dry_run {
        // A dry run makes no cluster call, so the release's fullname cannot be
        // discovered and the chart's no-override rule is the honest best guess.
        // `dry_run_fullname` computes it and emits the caveat that says so.
        let fullname = dry_run_fullname(&opts.release);
        return Ok(ClusterStatusOutput::DryRun(crate::ui::DryRunPlan {
            lines: std::iter::once(convergence::DRY_RUN_NOTE.to_owned())
                .chain(
                    status_commands(&opts, &fullname)
                        .iter()
                        .map(OpsCommand::display),
                )
                .collect(),
        }));
    }
    require_on_path("helm")?;
    require_on_path("kubectl")?;

    let helm_status = helm_status_cmd(&opts);
    let pods = pods_cmd(&opts);
    let (helm, pods_read, observed, fullname, host, computed, worker_claim_probe, mut upgrade) = tokio::join!(
        run_capture(&helm_status),
        run_capture(&pods),
        convergence::observe(&opts),
        release_fullname(&opts.namespace, &opts.release),
        discover_host(),
        tokio::time::timeout(
            VALUES_READ_FOR_GATE_TIMEOUT,
            fetch_release_computed_values(&opts),
        ),
        crate::worker_claims::select_cluster(&opts.namespace, &opts.release),
        super::upgrade::load_upgrade_status(&opts.namespace, &opts.release, None),
    );
    let computed = computed.unwrap_or_else(|_| {
        Err(crate::exit::CliError::failure("timed out reading computed Helm values").into())
    });

    let (helm_ok, helm_out, helm_err) = helm?;
    let field = |name: &str, default: &str| -> String {
        helm_out
            .lines()
            .find(|l| l.trim_start().starts_with(name))
            .and_then(|l| l.split_once(':'))
            .map(|(_, v)| v.trim().to_string())
            .unwrap_or_else(|| default.to_string())
    };
    let (release_state, revision) = if helm_ok {
        (field("STATUS:", "unknown"), field("REVISION:", "?"))
    } else {
        ("not found".to_string(), "none".to_string())
    };
    let release_missing_note = (!helm_ok).then(|| {
        format!(
            "release {} not found: {}",
            opts.release,
            helm_err.trim().lines().next().unwrap_or("no such release")
        )
    });

    let (ok, out, _) = pods_read?;
    let mut warnings: Vec<String> = Vec::new();
    let (mut pods, ready, total, mut unhealthy, sandbox_warnings) = if ok {
        let items: Vec<serde_json::Value> = serde_json::from_str::<serde_json::Value>(&out)
            .ok()
            .and_then(|v| v.get("items").and_then(|i| i.as_array()).cloned())
            .unwrap_or_default();
        collect_pod_summary(&items)
    } else {
        (Vec::new(), 0, 0, Vec::new(), Vec::new())
    };
    warnings.extend(sandbox_warnings);

    if !mail_probe_is_gated_off(computed.as_ref().ok().and_then(Option::as_ref)) {
        if let Ok(value) = serde_json::from_str::<serde_json::Value>(&out) {
            if let Some(items) = value.get("items").and_then(serde_json::Value::as_array) {
                for report in
                    crate::mail_channel::observe_pods(&opts.namespace, &opts.release, items).await
                {
                    match mail_verdict(&report) {
                        MailVerdict::Unknown => {
                            warnings.push(format!("{}: {}", report.pod, report.detail));
                        }
                        MailVerdict::Unhealthy => {
                            unhealthy.push(format!("{}: {}", report.pod, report.detail));
                        }
                        MailVerdict::Fine => {}
                    }
                    if let Some(row) = pods.iter_mut().find(|row| row.name == report.pod) {
                        row.status = format!("{}; {}", row.status, report.detail);
                        row.mail_channel = Some(report);
                    }
                }
            }
        }
    }

    match observed {
        Ok(observation) => unhealthy.extend(observation.issues),
        Err(error) => unhealthy.push(format!("convergence could not be verified: {error}")),
    }
    if !ok {
        unhealthy.push("could not list release pods".to_string());
    }

    let mut credentials = match &computed {
        Ok(Some(values)) => crate::forge_expiry::report(values, time::OffsetDateTime::now_utc()),
        _ => Vec::new(),
    };
    let read_health = !credentials.is_empty() && helm_ok;
    let factory_model_auth_mode =
        factory_model_auth_mode(computed.as_ref().ok().and_then(Option::as_ref));

    let (ui_url, langfuse_url, worker_claims, delivery, health) = tokio::join!(
        resolve_service_url(&opts, &fullname, "ui", "UI", &host, true),
        resolve_service_url(&opts, &fullname, "langfuse-web", "Langfuse", &host, false),
        worker_claim_probe.observe(),
        async {
            match serde_json::from_str::<serde_json::Value>(&out) {
                Ok(value) => {
                    let items = value
                        .get("items")
                        .and_then(serde_json::Value::as_array)
                        .cloned()
                        .unwrap_or_default();
                    crate::completion_outbox::observe_pods(&opts.namespace, &opts.release, &items)
                        .await
                }
                Err(_) => None,
            }
        },
        async {
            if read_health {
                Some(read_forge_credential_health(&opts, &fullname).await)
            } else {
                None
            }
        },
    );
    let urls = vec![ui_url, langfuse_url];

    match &worker_claims.state {
        crate::worker_claims::ClaimsState::ClaimsEnabled => {
            if let Some(row) = worker_claims
                .worker_pod
                .as_deref()
                .and_then(|pod| pods.iter_mut().find(|row| row.name == pod))
            {
                row.status.push_str("; claims enabled");
            }
        }
        crate::worker_claims::ClaimsState::Quiescing { .. }
        | crate::worker_claims::ClaimsState::QuiescingMetadataUnavailable { .. } => {
            unhealthy.push(worker_claims.state.status_diagnosis());
        }
        crate::worker_claims::ClaimsState::Unknown => {
            warnings.push(worker_claims.state.status_diagnosis());
        }
    }

    let delivery = match delivery {
        Some(report) => {
            if report.known() && report.degraded {
                unhealthy.push(report.detail.clone());
            } else if !report.known() {
                warnings.push(report.detail.clone());
            }
            report
        }
        None => crate::completion_outbox::Report::unknown(),
    };

    for line in &credentials {
        if let Some(warning) = &line.warning {
            warnings.push(format!("{}: {warning}", line.summary()));
        }
    }
    if let Some(health) = health {
        let (entries, read_failure) = match &health {
            Ok(report) => (Some(report.entries.as_slice()), None),
            Err(failure) => (None, Some(failure.describe())),
        };
        crate::forge_expiry::merge_authentication(&mut credentials, entries);
        let (rejected, unknown) =
            crate::forge_expiry::authentication_diagnoses(&credentials, read_failure);
        unhealthy.extend(rejected);
        warnings.extend(unknown);
    }

    if upgrade.known_good_version.is_none() && helm_ok {
        upgrade.known_good_version =
            Some(field("CHART:", "")).filter(|version| !version.trim().is_empty());
    }

    let context_error = unresolved_context_error(
        context_resolved,
        helm_ok,
        ok,
        &crate::kube_context::available_contexts(),
    );
    let convergence_fix = status_convergence_fix(&unhealthy);
    let output = ClusterStatusOutput::Status(Box::new(ClusterStatus {
        namespace: opts.namespace.clone(),
        revision,
        release_state,
        release_found: helm_ok,
        release_missing_note,
        pods,
        ready,
        total,
        unhealthy,
        warnings,
        pods_listed: ok,
        urls,
        delivery,
        upgrade,
        credentials,
        factory_model_auth_mode,
    }));
    let json = crate::ui::CliOutput::to_json(&output);
    if let Some(error) = context_error {
        return Err(crate::ui::ui().failed_report(&output, error.into()));
    }
    if json["healthy"] != true {
        return Err(crate::ui::ui().failed_report(
            &output,
            crate::exit::CliError::failure(format!(
                "target release has not converged: {}",
                json["pods"]["unhealthy"]
                    .as_array()
                    .map(|reasons| reasons
                        .iter()
                        .filter_map(serde_json::Value::as_str)
                        .collect::<Vec<_>>()
                        .join("; "))
                    .unwrap_or_default()
            ))
            .with_fix(convergence_fix)
            .into(),
        ));
    }
    Ok(output)
}

/// Output of `cluster down`: the dry-run plan, an operator abort, or the removed
/// release. `--json` emits a JSON object; the real path formerly ended in
/// `ui.payload` (suppressed under `--json`, #485).
#[derive(Debug)]
pub enum ClusterDownOutput {
    DryRun(crate::ui::DryRunPlan),
    Aborted,
    Down { release_was_absent: bool },
}

impl crate::ui::CliOutput for ClusterDownOutput {
    fn to_json(&self) -> serde_json::Value {
        match self {
            ClusterDownOutput::DryRun(plan) => plan.to_json(),
            ClusterDownOutput::Aborted => serde_json::json!({"down": false, "aborted": true}),
            ClusterDownOutput::Down { release_was_absent } => serde_json::json!({
                "down": true,
                "release_was_absent": release_was_absent,
            }),
        }
    }

    fn render(&self, ui: &crate::ui::Ui) {
        match self {
            ClusterDownOutput::DryRun(plan) => plan.render(ui),
            ClusterDownOutput::Aborted => ui.note("aborted"),
            ClusterDownOutput::Down { .. } => {
                ui.payload("curie is down");
                ui.note("The agents.x-k8s.io CRDs are left in place intentionally.");
            }
        }
    }
}

pub async fn down(opts: DownOpts) -> Result<ClusterDownOutput> {
    let ui = crate::ui::ui();
    let cmds = down_commands(&opts.common);
    if opts.common.dry_run {
        return Ok(ClusterDownOutput::DryRun(crate::ui::DryRunPlan {
            lines: vec![
                cmds[0].display(),
                hook_cleanup_resume_command(&opts.common),
                cmds[1].display(),
            ],
        }));
    }
    ui.warn(&format!(
        "this uninstalls release '{0}' in namespace '{1}', removes only that release's Helm hook Jobs, and deletes only namespaces carrying curietech.ai/created-by={0} AND curietech.ai/created-in={1}. Empty primary namespaces adopted by `cluster up` carry that pair; legacy unlabeled, foreign-content, foreign-owned, `--adopt`-adopted, and shared controller namespaces are retained",
        opts.common.release, opts.common.namespace
    ));
    if !opts.yes
        && !confirm(&format!(
            "This uninstalls release '{0}' in namespace '{1}', removes its Helm hook Jobs, and deletes only namespaces owned by the exact release/install-namespace pair; unowned or shared namespaces are retained. Continue? [y/N] ",
            opts.common.release, opts.common.namespace
        ))?
    {
        return Ok(ClusterDownOutput::Aborted);
    }
    require_on_path("helm")?;
    require_on_path("kubectl")?;

    let cl = ui.checklist();

    // helm uninstall, tolerating an already-absent release. On any OTHER failure
    // (e.g. a transient API-server blip) we do NOT bail: keep the stderr and fall
    // through to the sweep, so the run-created namespaces are never orphaned
    // (#767 fail-forward).
    let uninstall = &cmds[0];
    ui.plumbing(&format!("+ {}", uninstall.display()));
    let step = cl.step("uninstalling release");
    let (ok, out, helm_err) = match run_capture(uninstall).await {
        Ok(captured) => captured,
        Err(error) => (false, String::new(), format!("{error:#}")),
    };
    let helm_outcome = if ok {
        step.done("removed");
        HelmOutcome::Removed
    } else if helm_err.contains("not found") || out.contains("not found") {
        step.done("already absent");
        HelmOutcome::Absent
    } else {
        step.fail("failed");
        HelmOutcome::Failed
    };
    for line in out.lines().chain(helm_err.lines()) {
        ui.plumbing(line);
    }

    // Failed Helm hooks may be retained even after uninstall. Remove only Jobs
    // selected by this release's exact Helm labels and carrying `helm.sh/hook`.
    let step = cl.step("removing Helm hook Jobs");
    let mut hook_err = String::new();
    let hook_outcome = match namespace_probe(&opts.common.namespace).await {
        Ok(NamespaceProbe::Absent) => {
            step.done("namespace absent");
            HookOutcome::NoMatch
        }
        Err(error) => {
            hook_err = format!("{error:#}");
            step.fail("failed");
            HookOutcome::Failed
        }
        Ok(NamespaceProbe::Present(_)) => {
            let list = hook_jobs_cmd(&opts.common);
            ui.plumbing(&format!("+ {}", list.display()));
            match run_capture(&list).await {
                Err(error) => {
                    hook_err = format!("{error:#}");
                    step.fail("failed");
                    HookOutcome::Failed
                }
                Ok((false, _out, err)) => {
                    hook_err = err;
                    step.fail("failed");
                    HookOutcome::Failed
                }
                Ok((true, out, _err)) => match parse_hook_job_names(&out, &opts.common) {
                    Err(error) => {
                        hook_err = format!("{error:#}");
                        step.fail("failed");
                        HookOutcome::Failed
                    }
                    Ok(names) if names.is_empty() => {
                        step.done("no matching hooks");
                        HookOutcome::NoMatch
                    }
                    Ok(names) => {
                        let delete = hook_jobs_delete_cmd(&opts.common, &names);
                        ui.plumbing(&format!("+ {}", delete.display()));
                        match run_capture(&delete).await {
                            Err(error) => {
                                hook_err = format!("{error:#}");
                                step.fail("failed");
                                HookOutcome::Failed
                            }
                            Ok((false, out, err)) => {
                                for line in out.lines().chain(err.lines()) {
                                    ui.plumbing(line);
                                }
                                hook_err = err;
                                step.fail("failed");
                                HookOutcome::Failed
                            }
                            Ok((true, out, err)) => {
                                for line in out.lines().chain(err.lines()) {
                                    ui.plumbing(line);
                                }
                                if out.trim().is_empty() {
                                    step.done("already absent");
                                    HookOutcome::NoMatch
                                } else {
                                    step.done("removed");
                                    HookOutcome::Removed
                                }
                            }
                        }
                    }
                },
            }
        }
    };

    // Namespace sweep (runtime artifacts Helm does not own). Runs
    // UNCONDITIONALLY: it is Helm-independent by design (#707) and is what
    // actually stops compute, so a failed helm uninstall must not skip it. Not
    // `run_step`, which bails on a nonzero exit; here we tolerate and classify.
    let sweep = &cmds[1];
    ui.plumbing(&format!("+ {}", sweep.display()));
    let step = cl.step("sweeping namespaces");
    let (ok, out, sweep_err) = run_capture(sweep).await?;
    // #768: `--ignore-not-found` makes a zero-match selector exit 0 with EMPTY
    // stdout (no "namespace ... deleted" line), the same exit code an actual
    // removal gets. That is exactly the pre-existing-namespace case (#707
    // deliberately never stamps it), so a bare `ok` check cannot tell "nothing
    // to do" apart from "removed it"; only the stdout content can. Distinguish
    // them into their own outcome so `teardown_result` never claims compute was
    // stopped when the sweep matched nothing.
    let mut sweep_report = sweep_err.clone();
    let sweep_outcome = if ok {
        if out.trim().is_empty() {
            step.done("no matching namespaces");
            SweepOutcome::NoMatch
        } else {
            step.done("removed");
            SweepOutcome::Removed
        }
    } else if sweep_wait_expired(&sweep_err) {
        // An immediate RBAC or validation failure is not a wait expiry, so it
        // keeps the permanent exit class from #767. Only kubectl's own
        // "timed out waiting" wording opens this path. The post-timeout
        // deadline starts before the first diagnosis read.
        let permanent = step_is_permanent(matches!(helm_outcome, HelmOutcome::Failed), &helm_err)
            || step_is_permanent(matches!(hook_outcome, HookOutcome::Failed), &hook_err);
        let (interval, deadline) = extension_bounds();
        let started = tokio::time::Instant::now();
        let deadline_at = started + deadline;
        let resume_for = || {
            resume_command(
                &outstanding_steps(helm_outcome, hook_outcome, SweepOutcome::Failed),
                &opts.common,
            )
        };
        match diagnose_owned_namespace_wait(&opts.common, deadline_at).await {
            Diagnosis::Ready(rows) if !owned_namespace_wait_expired(false, rows.len()) => {
                // The namespace finished deleting between the sweep error and
                // the follow-up list. That is a completed sweep, not a failure.
                step.done("removed");
                SweepOutcome::Removed
            }
            Diagnosis::Ready(rows) if !permanent && rows.iter().all(|row| row.controller_owned) => {
                match poll_admitted_namespaces(&opts.common, interval, deadline_at, started, rows)
                    .await
                {
                    AdmittedPoll::Removed { waited } => {
                        ui.plumbing(&format!(
                            "namespace sweep extension waited {}ms",
                            waited.as_millis()
                        ));
                        step.done("removed");
                        SweepOutcome::Removed
                    }
                    AdmittedPoll::Expired { rows } => {
                        step.fail("still present");
                        for line in out.lines().chain(sweep_err.lines()) {
                            ui.plumbing(line);
                        }
                        let resume = resume_for();
                        return Err(crate::exit::CliError::transient(
                            format_owned_namespace_wait_after(
                                &rows,
                                &resume,
                                OWNED_NAMESPACE_EXTENDED_WAIT,
                            ),
                        )
                        .with_fix(resume)
                        .into());
                    }
                }
            }
            Diagnosis::Ready(rows) | Diagnosis::Unreadable { rows } if !permanent => {
                step.fail("still present");
                for line in out.lines().chain(sweep_err.lines()) {
                    ui.plumbing(line);
                }
                let resume = resume_for();
                return Err(
                    crate::exit::CliError::transient(format_owned_namespace_wait(&rows, &resume))
                        .with_fix(resume)
                        .into(),
                );
            }
            Diagnosis::Ready(rows) | Diagnosis::Unreadable { rows } => {
                if rows.is_empty() {
                    step.fail("failed");
                    SweepOutcome::Failed
                } else {
                    // A permanent helm or hook failure still decides the exit
                    // class. The sweep report carries the objects that remain.
                    step.fail("still present");
                    let resume = resume_for();
                    sweep_report = format_owned_namespace_wait(&rows, &resume);
                    SweepOutcome::Failed
                }
            }
        }
    } else {
        step.fail("failed");
        SweepOutcome::Failed
    };
    for line in out.lines().chain(sweep_report.lines()) {
        ui.plumbing(line);
    }

    // Pure decision (#767): success on a complete teardown, else a fail-forward
    // error whose exit class and message follow from the outcomes plus stderr.
    teardown_result(
        helm_outcome,
        hook_outcome,
        sweep_outcome,
        &helm_err,
        &hook_err,
        &sweep_report,
        &opts.common,
    )
}

// ---------------------------------------------------------------------------
// `cluster rollback` (#1899)
// ---------------------------------------------------------------------------

/// One row of `helm history -o json`. Only the fields the rollback decision
/// needs are modelled; helm adds others (`updated`, `app_version`) that are
/// deliberately ignored so a helm version bump cannot break parsing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HelmRevision {
    pub revision: u32,
    pub status: String,
    pub chart: String,
    pub app_version: String,
    pub description: String,
}

impl HelmRevision {
    /// Application version this Helm revision installed: `app_version` when
    /// helm supplied it, otherwise the trailing version on `chart`.
    pub fn application_version(&self) -> Option<String> {
        let app = self.app_version.trim();
        if !app.is_empty() {
            return Some(crate::schema_window::normalize_app_version(app));
        }
        crate::schema_window::version_from_chart(&self.chart)
    }
}

/// The revision statuses it is safe to roll back TO. Everything else
/// (`failed`, the four `pending-*` states, `uninstalling`, `uninstalled`,
/// `unknown`) names a revision helm never finished putting on the cluster, so
/// rolling back to it re-applies a manifest that was never known good.
const ROLLBACK_ELIGIBLE_STATUSES: [&str; 2] = ["deployed", "superseded"];

pub(crate) fn is_eligible_rollback_status(status: &str) -> bool {
    ROLLBACK_ELIGIBLE_STATUSES.contains(&status.trim().to_ascii_lowercase().as_str())
}

/// The revision the release is on right now.
///
/// Normally that is the one helm marks `deployed`. The fallback to the highest
/// revision is the real recovery case this verb exists for: when the newest
/// revision FAILED there is no `deployed` row at all, and treating the failed
/// revision as "current" is what lets the selector look below it.
fn current_revision(history: &[HelmRevision]) -> Option<u32> {
    history
        .iter()
        .filter(|r| r.status.trim().eq_ignore_ascii_case("deployed"))
        .map(|r| r.revision)
        .max()
        .or_else(|| history.iter().map(|r| r.revision).max())
}

/// [`current_revision`], or the error every entry point owes an operator whose
/// history came back empty. One copy on purpose: the wording here has already
/// been reworked twice, and a second hand-written copy would silently keep the
/// old text the next time it changes.
fn require_current_revision(history: &[HelmRevision]) -> Result<u32> {
    match current_revision(history) {
        Some(current) => Ok(current),
        None => Err(crate::exit::CliError::failure(
            "`helm history` returned no revisions for this release, so there is nothing to roll back to",
        )
        .with_fix("confirm the release name and namespace with `helm list -n <namespace>`")
        .into()),
    }
}

/// The INELIGIBLE revisions between `to` and `from`. The status filter is not
/// redundant: it is only the auto-select path that leaves nothing eligible in
/// the gap. An operator-named `--revision` can step over revisions that were
/// perfectly good, and reporting those as "not deployed/superseded" is a false
/// claim in both the note and the `--json` `skipped` field, so the list is
/// computed rather than assumed. Reporting the rest is the whole point of AC2.
///
/// Deduplicated defensively: [`parse_helm_history`] already collapses a corrupt
/// history to one row per revision, but this is pure over any slice a caller
/// hands it, and a number must never surface twice in the report.
fn skipped_between(history: &[HelmRevision], to: u32, from: u32) -> Vec<u32> {
    let mut skipped: Vec<u32> = history
        .iter()
        .filter(|r| r.revision > to && r.revision < from)
        .filter(|r| !is_eligible_rollback_status(&r.status))
        .map(|r| r.revision)
        .collect();
    skipped.sort_unstable();
    skipped.dedup();
    skipped
}

/// A resolved rollback: where the release is now, where it is going, and what
/// was stepped over on the way.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RollbackChoice {
    pub from_revision: u32,
    pub to_revision: u32,
    pub skipped: Vec<u32>,
    /// True only when `--allow-failed-revision` admitted a revision whose status
    /// is not `deployed`/`superseded`.
    pub forced: bool,
    /// True only when the newest revision is a `pending-rollback` whose
    /// recorded target was confirmed, so this choice finishes that interrupted
    /// rollback instead of restoring the serving revision (#4497).
    pub resumes_interrupted_rollback: bool,
}

/// The outcome of the pure selection. `NoEligible` is a legitimate reading of a
/// real history (a first install, or a release whose every prior revision
/// failed), not a parse error, so it is carried as a value and turned into the
/// operator-facing refusal by [`RollbackTarget::require_eligible`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RollbackTarget {
    Eligible(RollbackChoice),
    NoEligible { current: u32, skipped: Vec<u32> },
}

impl RollbackTarget {
    /// The chosen revision, or the AC4 refusal: never a silent no-op, and never
    /// a rollback to a revision helm never finished applying.
    pub fn require_eligible(self) -> Result<RollbackChoice> {
        match self {
            RollbackTarget::Eligible(choice) => Ok(choice),
            RollbackTarget::NoEligible { current, skipped } => {
                let detail = if skipped.is_empty() {
                    format!("revision {current} is the only revision in its history")
                } else {
                    format!(
                        "every revision below {current} ({}) has a status helm never finished applying",
                        skipped
                            .iter()
                            .map(u32::to_string)
                            .collect::<Vec<_>>()
                            .join(", ")
                    )
                };
                // The next step rides in the message as well as the fix: a bare
                // `CliError` shows only its message to a human presenter, so an
                // operator on a TTY would otherwise never learn there is one.
                Err(crate::exit::CliError::failure(format!(
                    "no revision is safe to roll back to: {detail}; inspect \
                     `helm history <release> -n <namespace>` and, if you accept the risk, name one \
                     explicitly with --revision <n> --allow-failed-revision"
                ))
                .with_fix(
                    "inspect `helm history <release> -n <namespace>` and, if you accept the risk, \
                     name one explicitly with --revision <n> --allow-failed-revision",
                )
                .into())
            }
        }
    }
}

/// Pick the serving revision when the newest revision above it is ineligible.
/// Otherwise pick the newest eligible revision strictly below the current one.
///
/// This preserves known good state after an interrupted or failed upgrade
/// (#4335). A `pending-rollback` newest revision is the one exception (#4497,
/// amending #4335 for that status only): its row records the operator's last
/// instruction as `Rollback to <N>`, and Helm history is the only place that
/// intent survives a kill. When N parses, is in history below the pending row,
/// is eligible, and carries the pending row's chart, the choice finishes that
/// rollback toward N. Otherwise selection refuses and names the explicit
/// choices, rather than silently restoring the serving revision the operator
/// was leaving. Every other ineligible newest status restores serving.
///
/// The status filter fixes #1899: a `cluster up` against a cluster with no
/// `runsc` RuntimeClass records a FAILED revision before its successful retry,
/// so the history alternates failed/superseded and the immediately preceding
/// revision -- the one bare `helm rollback` targets -- is a failed one. Skipping
/// ineligible statuses is what stops an operator having to know that.
///
/// Pure by construction so the decision is unit-testable with no cluster.
pub fn select_rollback_revision(history: &[HelmRevision]) -> Result<RollbackTarget> {
    let current = require_current_revision(history)?;

    if let Some(newest) = history
        .iter()
        .max_by_key(|row| row.revision)
        .filter(|row| row.revision > current && !is_eligible_rollback_status(&row.status))
    {
        if newest
            .status
            .trim()
            .eq_ignore_ascii_case("pending-rollback")
        {
            return resume_interrupted_rollback(history, newest, current);
        }
        return Ok(RollbackTarget::Eligible(RollbackChoice {
            from_revision: newest.revision,
            to_revision: current,
            skipped: skipped_between(history, current, newest.revision),
            forced: false,
            resumes_interrupted_rollback: false,
        }));
    }

    match history
        .iter()
        .filter(|r| r.revision < current && is_eligible_rollback_status(&r.status))
        .map(|r| r.revision)
        .max()
    {
        Some(to_revision) => Ok(RollbackTarget::Eligible(RollbackChoice {
            from_revision: current,
            to_revision,
            skipped: skipped_between(history, to_revision, current),
            forced: false,
            resumes_interrupted_rollback: false,
        })),
        None => Ok(RollbackTarget::NoEligible {
            current,
            skipped: skipped_between(history, 0, current),
        }),
    }
}

/// Validate an operator-named `--revision`. A revision that is not in the
/// history is always refused (helm would otherwise fail obscurely mid-rollback);
/// an ineligible status is refused unless `allow_failed` was passed, and the
/// refusal names both the status and the override so the operator does not have
/// to guess (AC3).
pub fn resolve_explicit_revision(
    history: &[HelmRevision],
    revision: u32,
    allow_failed: bool,
) -> Result<RollbackChoice> {
    let current = require_current_revision(history)?;

    let row = history.iter().find(|r| r.revision == revision).ok_or_else(|| {
        let known: Vec<String> = history.iter().map(|r| r.revision.to_string()).collect();
        crate::exit::CliError::usage(format!(
            "revision {revision} is not in this release's Helm history (it has {})",
            known.join(", ")
        ))
        .with_fix("run `curie cluster rollback` with no --revision to let it pick the newest safe revision")
    })?;

    let eligible = is_eligible_rollback_status(&row.status);
    if !eligible && !allow_failed {
        return Err(crate::exit::CliError::usage(format!(
            "revision {revision} has status `{}`, not `deployed` or `superseded`; \
             helm never finished applying it, so rolling back to it re-applies a manifest \
             that was never known good; pass --allow-failed-revision to roll back to it anyway, \
             or omit --revision to let Curie pick the newest safe one",
            row.status
        ))
        .with_fix("pass --allow-failed-revision to roll back to it anyway, or omit --revision to let Curie pick the newest safe one")
        .into());
    }

    Ok(RollbackChoice {
        from_revision: current,
        to_revision: revision,
        skipped: skipped_between(history, revision, current),
        forced: !eligible,
        resumes_interrupted_rollback: false,
    })
}

/// The target revision of an interrupted `helm rollback`, read from its
/// pending row's description. Helm writes that description as
/// `Rollback to %d` (helm pkg/action/rollback.go,
/// `Description = fmt.Sprintf("Rollback to %d", r.Version)`), so only that
/// exact shape, trimmed, with a nonempty run of ASCII digits that fits a
/// `u32`, is read as a target. Anything else is `None`.
pub(crate) fn interrupted_rollback_target(description: &str) -> Option<u32> {
    let digits = description.trim().strip_prefix("Rollback to ")?;
    if !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

/// Finish a `pending-rollback` newest revision toward its recorded target, or
/// refuse with both explicit choices when that target cannot be confirmed.
fn resume_interrupted_rollback(
    history: &[HelmRevision],
    pending: &HelmRevision,
    serving: u32,
) -> Result<RollbackTarget> {
    let target = interrupted_rollback_target(&pending.description)
        .and_then(|n| history.iter().find(|row| row.revision == n));
    if let Some(row) = target.filter(|row| {
        row.revision < pending.revision
            && is_eligible_rollback_status(&row.status)
            && row.chart == pending.chart
    }) {
        return Ok(RollbackTarget::Eligible(RollbackChoice {
            from_revision: pending.revision,
            to_revision: row.revision,
            skipped: skipped_between(history, row.revision, pending.revision),
            forced: false,
            resumes_interrupted_rollback: true,
        }));
    }
    let restore = format!("curie cluster rollback --revision {serving} --yes");
    let fix = match target {
        Some(row) => format!(
            "run curie cluster rollback --revision {} --yes to finish it, or {restore} to restore the serving revision",
            row.revision
        ),
        None => format!("run {restore} to restore the serving revision"),
    };
    Err(crate::exit::CliError::failure(format!(
        "revision {} is an interrupted rollback whose target cannot be confirmed; {fix}",
        pending.revision
    ))
    .with_fix(fix)
    .into())
}

/// Parse `helm history -o json`: an array of objects. Unknown fields are
/// tolerated (helm adds them across versions) and `revision` is accepted as a
/// JSON number or a string, since that shape has moved between helm releases.
/// Never panics on operator-visible input -- a malformed payload becomes a
/// `CliError` naming the command to run by hand.
pub fn parse_helm_history(json: &str) -> Result<Vec<HelmRevision>> {
    let malformed = |detail: String| {
        crate::exit::CliError::failure(format!(
            "could not read `helm history -o json` output: {detail}"
        ))
        .with_fix(
            "run `helm history <release> -n <namespace> -o json` by hand to see what helm returned",
        )
    };

    let rows: serde_json::Value =
        serde_json::from_str(json).map_err(|e| malformed(e.to_string()))?;
    let rows = rows
        .as_array()
        .ok_or_else(|| malformed("expected a JSON array of revisions".to_string()))?;

    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let revision = row
            .get("revision")
            .and_then(|v| {
                v.as_u64()
                    .or_else(|| v.as_str().and_then(|s| s.trim().parse::<u64>().ok()))
            })
            .and_then(|n| u32::try_from(n).ok())
            .ok_or_else(|| {
                malformed(format!("a revision has no usable `revision` field: {row}"))
            })?;
        let field = |name: &str| {
            row.get(name)
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .to_string()
        };
        // A row with no `status` is treated as `unknown`, which is ineligible:
        // the safe reading of a field we could not see is "not known good".
        let status = match field("status").as_str() {
            "" => "unknown".to_string(),
            s => s.to_string(),
        };
        out.push(HelmRevision {
            revision,
            status,
            chart: field("chart"),
            app_version: field("app_version"),
            description: field("description"),
        });
    }
    // The invariant every consumer below relies on: ascending by revision, and
    // exactly ONE row per revision number. Eligibility is a property of the
    // REVISION, not of a row, so both the auto-selector (which filters rows by
    // status) and `--revision` (which looks a row up) must read the same answer
    // for the same number. A truncated or corrupt helm secret can yield two
    // rows for one revision that disagree -- say 20 `superseded` and 20
    // `failed` -- and before collapsing them the two paths contradicted each
    // other: `--revision 20` refused it as failed while a bare rollback happily
    // picked it. A revision whose own history contradicts itself was never
    // known good, so it collapses to its ineligible reading: sort ineligible
    // first within a revision number (`false` orders before `true`), then keep
    // the first row of each run.
    out.sort_by_key(|r| (r.revision, is_eligible_rollback_status(&r.status)));
    out.dedup_by_key(|r| r.revision);
    Ok(out)
}

/// `helm history` for the release, as JSON. `--max 256` because helm's default
/// of 10 silently truncates the history, and a truncated history would make the
/// selector pick a revision that merely looks like the newest safe one.
pub fn helm_history_cmd(o: &CommonOpts) -> OpsCommand {
    OpsCommand::new(
        "helm",
        vec![
            plain("history"),
            plain(&o.release),
            plain("-n"),
            plain(&o.namespace),
            plain("-o"),
            plain("json"),
            plain("--max"),
            plain("256"),
        ],
    )
}

/// Read the manifest Helm retained for one selected revision.
fn helm_retained_manifest_cmd(o: &CommonOpts, revision: u32) -> OpsCommand {
    OpsCommand::new(
        "helm",
        vec![
            plain("get"),
            plain("manifest"),
            plain(&o.release),
            plain("-n"),
            plain(&o.namespace),
            plain("--revision"),
            plain(revision.to_string()),
        ],
    )
}

/// Read the live Alembic revision from the running API pod before Helm mutates.
pub fn live_schema_revision_cmd(o: &CommonOpts) -> OpsCommand {
    let deploy = chart_fullname(&o.release).resource("api");
    OpsCommand::new(
        "kubectl",
        vec![
            plain("exec"),
            plain("-n"),
            plain(&o.namespace),
            plain(format!("deploy/{deploy}")),
            plain("-c"),
            plain("api"),
            plain("--"),
            plain("alembic"),
            plain("-c"),
            plain("alembic.ini"),
            plain("current"),
        ],
    )
}

/// `helm rollback` to an explicit revision. Always explicit: the whole point of
/// the verb is that helm's own default target (the immediately preceding
/// revision) is the wrong one on a failed/superseded history.
pub fn helm_rollback_cmd(o: &CommonOpts, revision: u32) -> OpsCommand {
    helm_rollback_cmd_to(o, revision.to_string())
}

/// The revision slot of the rollback argv, as printed by `--dry-run` before the
/// history that decides it has been read.
const SELECTED_REVISION: &str = "<selected-revision>";

/// [`helm_rollback_cmd`] with the revision slot left as text, so the plan a dry
/// run prints and the command a live run executes are built by one function
/// rather than a builder and a `format!` that drift apart.
fn helm_rollback_cmd_to(o: &CommonOpts, revision: String) -> OpsCommand {
    OpsCommand::new(
        "helm",
        vec![
            plain("rollback"),
            plain(&o.release),
            plain(revision),
            plain("-n"),
            plain(&o.namespace),
        ],
    )
}

/// The commands `curie cluster rollback` runs (and prints under `--dry-run`):
/// the history read that decides the target, the live-schema probe, then the
/// rollback itself. A `None` revision is one the caller has not resolved yet,
/// and stands in the argv as [`SELECTED_REVISION`].
pub fn rollback_commands(o: &CommonOpts, revision: Option<u32>) -> Vec<OpsCommand> {
    let target = revision.map_or_else(|| SELECTED_REVISION.to_string(), |r| r.to_string());
    vec![
        helm_history_cmd(o),
        live_schema_revision_cmd(o),
        helm_rollback_cmd_to(o, target),
    ]
}

/// One printed plan line. `display()` everywhere, except that it shell-quotes
/// [`SELECTED_REVISION`] (the angle brackets are not shell-safe) into something
/// that reads like a literal argument. The placeholder is a prompt to the
/// reader, not a value, so it is unquoted back out; everything else in the line
/// keeps `display()`'s quoting and masking.
fn plan_line(cmd: &OpsCommand) -> String {
    cmd.display()
        .replace(&shell_quote(SELECTED_REVISION), SELECTED_REVISION)
}

/// Output of `cluster rollback`: the dry-run plan, an operator abort, or the
/// completed rollback. `skipped` is carried into `--json` so an agent sees the
/// revisions bare `helm rollback` would have landed on.
#[derive(Debug)]
pub enum ClusterRollbackOutput {
    DryRun(crate::ui::DryRunPlan),
    Aborted,
    RolledBack {
        from_revision: u32,
        to_revision: u32,
        skipped: Vec<u32>,
        forced: bool,
        resumed_interrupted_rollback: bool,
    },
}

impl crate::ui::CliOutput for ClusterRollbackOutput {
    fn to_json(&self) -> serde_json::Value {
        match self {
            ClusterRollbackOutput::DryRun(plan) => plan.to_json(),
            ClusterRollbackOutput::Aborted => {
                serde_json::json!({"rolled_back": false, "aborted": true})
            }
            ClusterRollbackOutput::RolledBack {
                from_revision,
                to_revision,
                skipped,
                forced,
                resumed_interrupted_rollback,
            } => serde_json::json!({
                "rolled_back": true,
                "from_revision": from_revision,
                "to_revision": to_revision,
                "skipped": skipped,
                "forced": forced,
                "resumed_interrupted_rollback": resumed_interrupted_rollback,
            }),
        }
    }

    fn render(&self, ui: &crate::ui::Ui) {
        match self {
            ClusterRollbackOutput::DryRun(plan) => plan.render(ui),
            ClusterRollbackOutput::Aborted => ui.note("aborted"),
            ClusterRollbackOutput::RolledBack {
                from_revision,
                to_revision,
                skipped,
                forced,
                ..
            } => {
                ui.payload(&format!(
                    "curie rolled back from revision {from_revision} to revision {to_revision}"
                ));
                if let Some(note) = skipped_note(skipped, *from_revision) {
                    ui.note(&note);
                }
                if *forced {
                    ui.warn(&format!(
                        "revision {to_revision} was admitted by --allow-failed-revision; helm never finished applying it, so verify the release with `curie cluster status`"
                    ));
                }
            }
        }
    }
}

/// The AC2 line: which revisions were passed over, and -- only when it is
/// actually so -- which of them a bare `helm rollback` would have targeted.
///
/// helm's own default target is always the revision immediately below `from`,
/// so that half of the sentence is true only when the highest skipped revision
/// IS `from - 1`. On an explicit `--revision` the gap can contain eligible
/// revisions that are not in this list, and naming the highest ineligible one
/// as helm's target would be a fabrication. `None` when nothing was skipped, so
/// the common case stays quiet.
fn skipped_note(skipped: &[u32], from: u32) -> Option<String> {
    let highest = *skipped.iter().max()?;
    let list = skipped
        .iter()
        .map(u32::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    Some(if from.checked_sub(1) == Some(highest) {
        format!(
            "skipped revision(s) {list} (not deployed/superseded); a bare `helm rollback` would have targeted {highest}"
        )
    } else {
        format!("skipped revision(s) {list} (not deployed/superseded)")
    })
}

const LIVE_SCHEMA_PROBE_OVERRIDE_FIX: &str =
    "pass --live-schema-revision <rev> with the live Alembic revision so the schema-window check can run without the API pod";

fn retained_manifest_guidance(
    common: &CommonOpts,
    revision: u32,
    published_head: &str,
    remediation: Option<&str>,
) -> String {
    let inspect = helm_retained_manifest_cmd(common, revision);
    let raw_rollback = helm_rollback_cmd(common, revision);
    let remediation = remediation
        .map(|text| format!(" {text}."))
        .unwrap_or_default();
    format!(
        "inspect `{}`; an absent ConfigMap labeled app.kubernetes.io/component=schema-compat identifies the published artifact with schema head {published_head}.{remediation} Only after accepting the schema risk, the operator owns using `{}` directly outside Curie's guarded rollback",
        inspect.display(),
        raw_rollback.display()
    )
}

fn retained_manifest_fix(common: &CommonOpts, revision: u32, published_head: &str) -> String {
    retained_manifest_guidance(
        common,
        revision,
        published_head,
        Some("repair Helm access or the retained metadata and retry"),
    )
}

/// After the catalog window refuses an unambiguous target, admit it only when
/// its retained manifest carries the build's own ADR 0142 schema-compat
/// metadata, that declared window passes
/// [`crate::schema_window::declared_window_within_release`], and it contains
/// the live revision. Any failure keeps the original refusal.
async fn declared_window_admits_rollback(
    common: &CommonOpts,
    ui: &crate::ui::Ui,
    revision: u32,
    target_app: &str,
    live: &str,
) -> bool {
    retained_declared_window(common, ui, revision, target_app)
        .await
        .is_some_and(|declared| {
            crate::schema_window::declared_window_within_release(target_app, &declared)
                && crate::schema_window::live_in_window(live, &declared)
        })
}

/// The window a revision's retained manifest declares through the build's own
/// ADR 0142 schema-compat metadata, or `None` on any read, identity or window
/// failure, including a published artifact with no such metadata.
async fn retained_declared_window(
    common: &CommonOpts,
    ui: &crate::ui::Ui,
    revision: u32,
    app_version: &str,
) -> Option<crate::schema_window::Window> {
    let manifest_cmd = helm_retained_manifest_cmd(common, revision);
    ui.plumbing(&format!("+ {}", manifest_cmd.display()));
    let Ok((true, manifest_out, _)) = run_capture(&manifest_cmd).await else {
        return None;
    };
    let Ok(crate::schema_compat::RetainedManifestIdentity::Candidate(metadata)) =
        crate::schema_compat::classify_retained_manifest(&manifest_out, app_version)
    else {
        return None;
    };
    crate::schema_window::candidate_window(&metadata.schema_min, &metadata.schema_head).ok()
}

/// History builds a refused rollback may name as its fail-forward target
/// because their retained manifests declare a window that passes
/// [`crate::schema_window::declared_window_within_release`] and contains
/// `live`. Only rows that could change the answer are read: a deployed or
/// superseded revision (one Helm never finished applying is no evidence its
/// build ran), whose version is catalogued unambiguously, whose catalog window
/// does not already contain `live`, and which outranks the best target found so
/// far. Newest revisions are read first, so one build per version is kept, from
/// its highest revision. Any failure skips the row: the hint falls back to the
/// catalog text and never errors.
async fn declared_fail_forward_builds(
    common: &CommonOpts,
    ui: &crate::ui::Ui,
    history: &[HelmRevision],
    live: &str,
) -> Vec<crate::schema_window::DeclaredBuild> {
    let history_apps = history_application_versions(history);
    let mut best =
        crate::schema_window::newest_fail_forward(history_apps.iter().map(String::as_str), live);
    let mut rows: Vec<&HelmRevision> = history
        .iter()
        .filter(|row| is_eligible_rollback_status(&row.status))
        .collect();
    rows.sort_by_key(|row| std::cmp::Reverse(row.revision));
    let mut builds = Vec::new();
    for row in rows {
        let Some(app_version) = row.application_version() else {
            continue;
        };
        let Some(catalog) = crate::schema_window::window_for(&app_version) else {
            continue;
        };
        if catalog.artifact_identity_ambiguous
            || crate::schema_window::live_in_window(live, &catalog)
            || !crate::schema_window::version_outranks(&app_version, best.as_deref())
        {
            continue;
        }
        let Some(window) = retained_declared_window(common, ui, row.revision, &app_version).await
        else {
            continue;
        };
        if !crate::schema_window::declared_window_within_release(&app_version, &window)
            || !crate::schema_window::live_in_window(live, &window)
        {
            continue;
        }
        best = Some(app_version.clone());
        builds.push(crate::schema_window::DeclaredBuild {
            app_version,
            helm_revision: row.revision,
            window,
        });
    }
    builds
}

async fn probe_live_schema_revision(common: &CommonOpts, ui: &crate::ui::Ui) -> Result<String> {
    require_on_path("kubectl")?;
    let probe = live_schema_revision_cmd(common);
    ui.plumbing(&format!("+ {}", probe.display()));
    let (ok, probe_out, probe_err) = run_capture(&probe).await?;
    if !ok {
        let detail = crate::schema_window::redact_probe_text(
            probe_err
                .trim()
                .lines()
                .next()
                .unwrap_or("kubectl exec exited nonzero with no message"),
        );
        return Err(crate::exit::CliError::failure(format!(
            "refusing rollback: could not read the live database revision from the API pod: {detail}"
        ))
        .with_fix(LIVE_SCHEMA_PROBE_OVERRIDE_FIX)
        .into());
    }
    crate::schema_window::parse_alembic_current_output(&probe_out).ok_or_else(|| {
        crate::exit::CliError::failure(
            "refusing rollback: the API pod did not report a live database revision",
        )
        .with_fix(LIVE_SCHEMA_PROBE_OVERRIDE_FIX)
        .into()
    })
}

/// Fix a schema-gated dry run carries when no live revision was asserted: the
/// fail-forward version depends on a revision the dry run never probes.
const DRY_RUN_FAIL_FORWARD_FIX: &str = "the newest safe fail-forward version depends on the live database revision; pass --live-schema-revision <id> to name it";

/// One shape for every rollback schema-gate refusal. The next step rides in the
/// message as well as the fix, as in [`RollbackTarget::require_eligible`]: the
/// human presenter shows only the message, and `--json` keeps `fix`.
fn schema_gate_refusal(message: &str, fix: &str) -> anyhow::Error {
    crate::exit::CliError::failure(format!("{message}; {fix}"))
        .with_fix(fix)
        .into()
}

/// The operator-asserted `--live-schema-revision`, or the refusal both the dry
/// run and the real run return when it names no revision.
fn parse_asserted_live_schema_revision(raw: &str) -> Result<String> {
    crate::schema_window::parse_alembic_current_output(raw).ok_or_else(|| {
        schema_gate_refusal(
            "refusing rollback: --live-schema-revision did not contain a database revision",
            "pass a revision id such as 0039",
        )
    })
}

/// The application version the selected target revision installed, or the
/// refusal both the dry run and the real run return when it has none.
fn require_target_application_version(
    history: &[HelmRevision],
    to_revision: u32,
) -> Result<String> {
    history
        .iter()
        .find(|row| row.revision == to_revision)
        .and_then(HelmRevision::application_version)
        .ok_or_else(|| {
            schema_gate_refusal(
                &format!(
                    "refusing rollback to Helm revision {to_revision}: no application version on that revision"
                ),
                "inspect `helm history <release> -n <namespace> -o json` and fail forward to a revision whose app_version is catalogued",
            )
        })
}

/// The offline half of the rollback schema gate, run by a dry run: the target
/// has an application version and the embedded catalog declares its range. The
/// live window stays real-run only, so a live revision here only names the
/// fail-forward version in the refusal. The dry run names only catalogued
/// versions because it reads no retained manifests.
fn dry_run_schema_catalog_check(
    history: &[HelmRevision],
    to_revision: u32,
    live_schema_revision: Option<&str>,
) -> Result<()> {
    let live = live_schema_revision
        .map(parse_asserted_live_schema_revision)
        .transpose()?;
    let target_app = require_target_application_version(history, to_revision)?;
    if crate::schema_window::window_for(&target_app).is_some() {
        return Ok(());
    }
    let refusal = match live {
        Some(live) => crate::schema_window::missing_target_window_refusal(
            &target_app,
            &live,
            &history_application_versions(history),
            &[],
        ),
        None => crate::schema_window::SchemaRefusal {
            message: crate::schema_window::missing_target_window_message(&target_app),
            fix: DRY_RUN_FAIL_FORWARD_FIX.to_string(),
        },
    };
    Err(schema_gate_refusal(&refusal.message, &refusal.fix))
}

fn history_application_versions(history: &[HelmRevision]) -> Vec<String> {
    history
        .iter()
        .filter_map(HelmRevision::application_version)
        .collect()
}

pub async fn rollback(opts: RollbackOpts) -> Result<ClusterRollbackOutput> {
    let ui = crate::ui::ui();
    let history_cmd = helm_history_cmd(&opts.common);

    require_on_path("helm")?;

    ui.plumbing(&format!("+ {}", history_cmd.display()));
    let (ok, history_out, history_err) = run_capture(&history_cmd).await?;
    if !ok {
        // A missing release fails HERE, with helm's own words, rather than
        // downstream as a misleading "no eligible revision" (AC6).
        let detail = history_err
            .trim()
            .lines()
            .next()
            .unwrap_or("helm exited nonzero with no message");
        return Err(crate::exit::CliError::failure(format!(
            "could not read the Helm history of release '{}' in namespace '{}': {detail}",
            opts.common.release, opts.common.namespace
        ))
        .with_fix(format!(
            "confirm the release exists with `helm list -n {}`",
            opts.common.namespace
        ))
        .into());
    }
    let history = parse_helm_history(&history_out)?;

    let choice = match opts.revision {
        Some(revision) => {
            resolve_explicit_revision(&history, revision, opts.allow_failed_revision)?
        }
        None => select_rollback_revision(&history)?.require_eligible()?,
    };

    if opts.common.dry_run {
        if !opts.disable_schema_gate {
            dry_run_schema_catalog_check(
                &history,
                choice.to_revision,
                opts.live_schema_revision.as_deref(),
            )?;
        }
        let target = history
            .iter()
            .find(|row| row.revision == choice.to_revision)
            .context("selected rollback revision is missing from Helm history")?;
        let skipped = if choice.skipped.is_empty() {
            "none".to_string()
        } else {
            choice
                .skipped
                .iter()
                .map(u32::to_string)
                .collect::<Vec<_>>()
                .join(", ")
        };
        let mut lines: Vec<String> = rollback_commands(&opts.common, Some(choice.to_revision))
            .iter()
            .map(plan_line)
            .collect();
        if choice.resumes_interrupted_rollback {
            lines.push(interrupted_rollback_note(&choice));
        }
        lines.push(format!(
            "selected revision {} ({}, {}) from revision {}; skipped {}",
            choice.to_revision, target.status, target.chart, choice.from_revision, skipped
        ));
        return Ok(ClusterRollbackOutput::DryRun(crate::ui::DryRunPlan {
            lines,
        }));
    }

    if !opts.disable_schema_gate {
        let history_apps = history_application_versions(&history);
        let live = match opts.live_schema_revision.as_deref() {
            Some(raw) => parse_asserted_live_schema_revision(raw)?,
            None => probe_live_schema_revision(&opts.common, ui).await?,
        };
        let target_app = require_target_application_version(&history, choice.to_revision)?;
        let Some(catalog_window) = crate::schema_window::window_for(&target_app) else {
            let declared = declared_fail_forward_builds(&opts.common, ui, &history, &live).await;
            let refusal = crate::schema_window::missing_target_window_refusal(
                &target_app,
                &live,
                &history_apps,
                &declared,
            );
            return Err(schema_gate_refusal(&refusal.message, &refusal.fix));
        };
        let catalog_ambiguous = catalog_window.artifact_identity_ambiguous;
        let (resolved_window, published_identity_fix) = if catalog_ambiguous {
            let manifest_cmd = helm_retained_manifest_cmd(&opts.common, choice.to_revision);
            ui.plumbing(&format!("+ {}", manifest_cmd.display()));
            let (ok, manifest_out, manifest_err) = run_capture(&manifest_cmd).await?;
            let fix = retained_manifest_fix(
                &opts.common,
                choice.to_revision,
                &catalog_window.schema_head,
            );
            if !ok {
                let detail = crate::schema_window::redact_probe_text(
                    manifest_err
                        .trim()
                        .lines()
                        .next()
                        .unwrap_or("helm get manifest exited nonzero with no message"),
                );
                return Err(crate::exit::CliError::failure(format!(
                    "refusing rollback to application {target_app}: could not establish the selected artifact identity from its retained manifest: {detail}"
                ))
                .with_fix(fix)
                .into());
            }
            match crate::schema_compat::classify_retained_manifest(&manifest_out, &target_app) {
                Ok(crate::schema_compat::RetainedManifestIdentity::Published) => {
                    let guidance = retained_manifest_guidance(
                        &opts.common,
                        choice.to_revision,
                        &catalog_window.schema_head,
                        None,
                    );
                    (catalog_window, Some(guidance))
                }
                Ok(crate::schema_compat::RetainedManifestIdentity::Candidate(metadata)) => {
                    let candidate = crate::schema_window::candidate_window(
                        &metadata.schema_min,
                        &metadata.schema_head,
                    )
                    .map_err(|error| {
                        crate::exit::CliError::failure(format!(
                            "refusing rollback to application {target_app}: {}",
                            crate::schema_window::redact_probe_text(&error)
                        ))
                        .with_fix(fix.clone())
                    })?;
                    (candidate, None)
                }
                Err(error) => {
                    return Err(crate::exit::CliError::failure(format!(
                        "refusing rollback to application {target_app}: could not establish the selected artifact identity: {}",
                        crate::schema_window::redact_probe_text(&error)
                    ))
                    .with_fix(fix)
                    .into());
                }
            }
        } else {
            (catalog_window, None)
        };
        let admitted = crate::schema_window::live_in_window(&live, &resolved_window)
            || (!catalog_ambiguous
                && declared_window_admits_rollback(
                    &opts.common,
                    ui,
                    choice.to_revision,
                    &target_app,
                    &live,
                )
                .await);
        if !admitted {
            // Only a refusal reads history manifests for the fail-forward hint,
            // so an admitted rollback adds no Helm calls.
            let declared = declared_fail_forward_builds(&opts.common, ui, &history, &live).await;
            if let Err(refusal) = crate::schema_window::check_target_schema(
                &target_app,
                &resolved_window,
                &live,
                &history_apps,
                &declared,
            ) {
                let fix = published_identity_fix
                    .map(|identity| format!("{}. {identity}", refusal.fix))
                    .unwrap_or(refusal.fix);
                return Err(schema_gate_refusal(&refusal.message, &fix));
            }
        }
        if opts.live_schema_revision.is_some() {
            ui.warn(&format!(
                "schema window checked against operator-asserted live revision {live}; the API pod was not probed"
            ));
        }
    }

    // Disclosed BEFORE the prompt, and on stderr like `cluster down` does it:
    // the operator confirms knowing both the target and what was passed over,
    // which is the difference this verb exists to make. It cannot go through
    // `payload` -- ADR-0021 (#474) reserves that channel for `CliOutput::render`,
    // and routing it here told an operator who then declined the prompt that the
    // release was rolling back, on stdout, while printing it twice on success.
    if choice.resumes_interrupted_rollback {
        ui.note(&interrupted_rollback_note(&choice));
    }
    ui.note(&format!(
        "rolling release '{}' back from revision {} to revision {}",
        opts.common.release, choice.from_revision, choice.to_revision
    ));
    if let Some(note) = skipped_note(&choice.skipped, choice.from_revision) {
        ui.warn(&note);
    }

    if !opts.yes
        && !confirm(&format!(
            "This rolls back release '{}' in namespace '{}' from revision {} to revision {}. Continue? [y/N] ",
            opts.common.release, opts.common.namespace, choice.from_revision, choice.to_revision
        ))?
    {
        return Ok(ClusterRollbackOutput::Aborted);
    }

    let cl = ui.checklist();
    let rollback_cmd = helm_rollback_cmd(&opts.common, choice.to_revision);
    ui.plumbing(&format!("+ {}", rollback_cmd.display()));
    let step = cl.step("rolling back release");
    let (ok, out, err) = run_capture(&rollback_cmd).await?;
    for line in out.lines().chain(err.lines()) {
        ui.plumbing(line);
    }
    if !ok {
        step.fail("failed");
        let detail = err
            .trim()
            .lines()
            .next()
            .unwrap_or("helm exited nonzero with no message");
        return Err(crate::exit::CliError::failure(format!(
            "helm could not roll release '{}' back to revision {}: {detail}",
            opts.common.release, choice.to_revision
        ))
        .with_fix(format!(
            "inspect the release with `curie cluster status --release {} --namespace {}`",
            opts.common.release, opts.common.namespace
        ))
        .into());
    }
    super::runner_templates::reconcile(&opts.common).await?;
    super::runner_templates::verify(&opts.common).await?;
    step.done("rolled back");

    Ok(ClusterRollbackOutput::RolledBack {
        from_revision: choice.from_revision,
        to_revision: choice.to_revision,
        skipped: choice.skipped,
        forced: choice.forced,
        resumed_interrupted_rollback: choice.resumes_interrupted_rollback,
    })
}

/// The sentence a dry run and the pre-prompt note share when a bare rollback
/// finishes an interrupted one (#4497).
fn interrupted_rollback_note(choice: &RollbackChoice) -> String {
    format!(
        "revision {} is an interrupted rollback to revision {}; resuming it",
        choice.from_revision, choice.to_revision
    )
}

/// Read a y/N confirmation from stderr/stdin for `down` when `--yes` is absent.
/// Prompt on stderr for a y/N confirmation of a destructive action, returning
/// whether the operator affirmed. The one canonical implementation (#497): every
/// destructive verb passes its own fully-formed prompt (ending in `[y/N] `). A
/// non-interactive session (piped/agent stdin) can never answer, so it refuses
/// with the `--yes` remediation instead of blocking on a read that never returns.
pub(crate) fn confirm(prompt: &str) -> Result<bool> {
    use std::io::{IsTerminal, Write};
    if !std::io::stdin().is_terminal() {
        return Err(crate::exit::CliError::usage(
            "refusing to prompt for confirmation in a non-interactive session; re-run with --yes to proceed",
        )
        .with_fix("pass --yes")
        .into());
    }
    eprint!("{prompt}");
    std::io::stderr().flush().ok();
    let mut line = String::new();
    std::io::stdin()
        .read_line(&mut line)
        .context("reading confirmation from stdin")?;
    Ok(matches!(line.trim(), "y" | "Y" | "yes" | "Yes"))
}

/// One pod's row in the `cluster status` table.
#[derive(Debug)]
pub struct PodRow {
    pub name: String,
    pub ready: String,
    pub status: String,
    pub mail_channel: Option<crate::mail_channel::Report>,
}

impl PodRow {
    fn to_json(&self) -> serde_json::Value {
        let mut row =
            serde_json::json!({"pod": self.name, "ready": self.ready, "status": self.status});
        if let Some(report) = &self.mail_channel {
            row["mail_channel"] = serde_json::to_value(report).expect("mail_channel serializes");
        }
        row
    }
}

/// Render the collected pod rows as a borderless table to stdout (human path).
fn render_pod_table(ui: &crate::ui::Ui, pods: &[PodRow]) {
    if pods.is_empty() {
        return;
    }
    let rows: Vec<Vec<String>> = pods
        .iter()
        .map(|p| vec![p.name.clone(), p.ready.clone(), p.status.clone()])
        .collect();
    ui.payload_plain(&crate::ui::table(&["pod", "ready", "status"], &rows, &[]));
}

/// The operator remedy for a status convergence failure. A rejected static
/// token is repaired by the Secret merge patch. Any other remaining reason
/// keeps the rollout sentence. When both are present, the token sentence
/// comes first and the two sentences are joined with "; ".
fn status_convergence_fix(unhealthy: &[String]) -> String {
    const ROLLOUT_FIX: &str = "inspect the unhealthy rollout reasons, correct the target configuration and rerun `curie cluster up`";
    const TOKEN_FIX: &str = "replace the rejected static token with the Secret merge patch in docs/guides/dark-factory-quickstart.md#replace-a-static-token, then rerun `curie cluster status`";
    let token = unhealthy
        .iter()
        .any(|reason| reason.contains("authentication rejected"));
    let rollout = unhealthy
        .iter()
        .any(|reason| !reason.contains("authentication rejected"));
    match (token, rollout) {
        (true, false) => TOKEN_FIX.to_string(),
        (true, true) => format!("{TOKEN_FIX}; {ROLLOUT_FIX}"),
        _ => ROLLOUT_FIX.to_string(),
    }
}

/// The first container waiting reason on a pod. Init containers are checked
/// first because they start first; a failing init is the reason a sandbox
/// cannot start, ahead of a later app-container waiting reason.
fn first_container_waiting_reason(pod: &serde_json::Value) -> Option<&str> {
    let status = pod.get("status")?;
    for field in ["initContainerStatuses", "containerStatuses"] {
        let Some(containers) = status.get(field).and_then(|value| value.as_array()) else {
            continue;
        };
        for container in containers {
            if let Some(reason) = container
                .get("state")
                .and_then(|state| state.get("waiting"))
                .and_then(|waiting| waiting.get("reason"))
                .and_then(|reason| reason.as_str())
                .filter(|reason| !reason.is_empty())
            {
                return Some(reason);
            }
        }
    }
    None
}

fn sandbox_not_ready_warning(name: &str, phase: &str, waiting: Option<&str>) -> String {
    match waiting {
        Some(waiting) => format!(
            "{name} is a runtime sandbox that is not ready (phase {phase}, waiting {waiting})"
        ),
        None => format!("{name} is a runtime sandbox that is not ready (phase {phase})"),
    }
}

/// Summarise `kubectl get pods` output into (rows, ready count, steady-state
/// total, names of pods not Running, runtime-sandbox warnings) WITHOUT
/// printing, so the caller can render or serialize it (#485). Terminal
/// (`Succeeded`, `Failed`, `Completed`) and terminating pods stay in the rows
/// but are excluded from the tally; a kubelet eviction leaves a `Failed` pod
/// its ReplicaSet never deletes (#4496). A `curie-thread-` pod is a runtime
/// sandbox: it stays in the rows, and a not-ready one is warned with its phase
/// and the first container waiting reason when one is present, but it is
/// left out of the tally and the convergence list. That exclusion has no age
/// bound, so a sandbox stuck not ready stays out of the exit code.
fn collect_pod_summary(
    pods: &[serde_json::Value],
) -> (Vec<PodRow>, usize, usize, Vec<String>, Vec<String>) {
    let mut ready = 0usize;
    let mut total = 0usize;
    let mut unhealthy: Vec<String> = Vec::new();
    let mut sandbox_warnings: Vec<String> = Vec::new();
    let mut table_rows: Vec<PodRow> = Vec::new();
    for pod in pods {
        let name = pod
            .get("metadata")
            .and_then(|m| m.get("name"))
            .and_then(|n| n.as_str())
            .unwrap_or("?")
            .to_string();
        let terminating = pod
            .get("metadata")
            .and_then(|m| m.get("deletionTimestamp"))
            .is_some();
        let phase = pod
            .get("status")
            .and_then(|s| s.get("phase"))
            .and_then(|p| p.as_str())
            .unwrap_or("");
        let reason = pod
            .get("status")
            .and_then(|s| s.get("reason"))
            .and_then(|r| r.as_str())
            .unwrap_or("");
        let containers = pod
            .get("status")
            .and_then(|s| s.get("containerStatuses"))
            .and_then(|c| c.as_array());
        let (ready_n, total_m) = match containers {
            Some(cs) => {
                let m = cs.len();
                let n = cs
                    .iter()
                    .filter(|c| c.get("ready").and_then(|r| r.as_bool()) == Some(true))
                    .count();
                (n, m)
            }
            None => (0, 0),
        };
        let ready_col = format!("{ready_n}/{total_m}");
        let display_status = if terminating {
            "Terminating"
        } else if !reason.is_empty() {
            convergence::reason(reason)
        } else {
            phase
        };
        table_rows.push(PodRow {
            name: name.clone(),
            ready: ready_col,
            status: display_status.to_string(),
            mail_channel: None,
        });
        if phase == "Succeeded" || phase == "Failed" || reason == "Completed" || terminating {
            continue;
        }
        let all_ready = total_m > 0 && ready_n == total_m;
        if name.starts_with("curie-thread-") {
            if phase != "Running" || !all_ready {
                sandbox_warnings.push(sandbox_not_ready_warning(
                    &name,
                    phase,
                    first_container_waiting_reason(pod),
                ));
            }
            continue;
        }
        total += 1;
        if all_ready {
            ready += 1;
        }
        if phase != "Running" {
            unhealthy.push(name);
        }
    }
    (table_rows, ready, total, unhealthy, sandbox_warnings)
}

/// Resolve a routable node host: kubeconfig cluster server hostname, falling
/// back to the first node's InternalIP. None when neither is available.
async fn resolve_node_host() -> Option<String> {
    if let Ok((true, out, _)) = run_capture(&kubeconfig_host_cmd()).await {
        if let Some(host) = host_from_server_url(out.trim()) {
            return Some(host);
        }
    }
    if let Ok((true, out, _)) = run_capture(&nodes_cmd()).await {
        if let Some(ip) = node_internal_ip(&out) {
            return Some(ip);
        }
    }
    None
}

/// Resolve the node host: the kubeconfig cluster server hostname, falling back
/// to the first node's InternalIP, then to the literal `localhost`.
async fn discover_host() -> String {
    resolve_node_host()
        .await
        .unwrap_or_else(|| "localhost".to_string())
}

/// Format an `http://host:port<path>` URL for a node, bracketing an IPv6 host
/// literal so the authority is valid (`::1` -> `[::1]`). `host` is expected
/// unbracketed (as `resolve_node_host` returns it); `path` is appended verbatim
/// (`/api`, `/?api=1`, or `""`).
fn node_http_url(host: &str, port: u16, path: &str) -> String {
    if host.contains(':') {
        format!("http://[{host}]:{port}{path}")
    } else {
        format!("http://{host}:{port}{path}")
    }
}

/// A usage error (exit 2) whose fix hint points the operator at `--api-url`,
/// the escape hatch for every UI-proxy discovery failure.
fn api_url_usage_err(msg: impl Into<String>) -> anyhow::Error {
    crate::exit::CliError::usage(msg)
        .with_fix("pass --api-url")
        .into()
}

/// A usage error (exit 2) whose fix hint points the operator at `--api-key`,
/// the escape hatch when the release's API key cannot be read from its Secret.
fn api_key_usage_err(msg: impl Into<String>) -> anyhow::Error {
    crate::exit::CliError::usage(msg)
        .with_fix("pass --api-key")
        .into()
}

/// A release-state failure while discovering an API key. The release cannot be
/// authenticated until its state is known, so do not suggest an API key as a
/// remedy for an unreadable Helm inspection.
fn api_key_state_err(namespace: &str, release: &str, msg: impl Into<String>) -> anyhow::Error {
    crate::exit::CliError::usage(msg)
        .with_fix(format!(
            "run `curie cluster status --namespace {namespace} --release {release}` and retry"
        ))
        .into()
}

fn helm_release_entries(output: &str) -> Result<Vec<serde_json::Value>> {
    let releases: serde_json::Value =
        serde_json::from_str(output.trim()).context("malformed Helm release list JSON")?;
    releases
        .as_array()
        .cloned()
        .context("malformed Helm release list JSON: expected an array")
}

/// Find the requested release's Helm status in a `helm list -o json` result.
/// Missing releases are a valid result; malformed Helm output is not.
fn helm_release_status(output: &str, release: &str) -> Result<Option<String>> {
    let releases = helm_release_entries(output)?;
    let Some(found) = releases
        .iter()
        .find(|entry| entry.get("name").and_then(|name| name.as_str()) == Some(release))
    else {
        return Ok(None);
    };
    found
        .get("status")
        .and_then(|status| status.as_str())
        .map(|status| Some(status.to_string()))
        .context("malformed Helm release list JSON: release has no status")
}

/// Find a deployed release with the requested name in another namespace.
/// The all-namespace Helm listing makes a same-name alternate explicit rather
/// than guessing that a credential override can repair a failed release.
fn deployed_release_namespace(
    output: &str,
    release: &str,
    requested_namespace: &str,
) -> Result<Option<String>> {
    let releases = helm_release_entries(output)?;

    for entry in releases {
        if entry.get("name").and_then(|name| name.as_str()) != Some(release)
            || !entry
                .get("status")
                .and_then(|status| status.as_str())
                .is_some_and(|status| status.eq_ignore_ascii_case("deployed"))
        {
            continue;
        }
        let namespace = entry
            .get("namespace")
            .and_then(|namespace| namespace.as_str())
            .context("malformed Helm release list JSON: deployed release has no namespace")?;
        if namespace != requested_namespace {
            return Ok(Some(namespace.to_string()));
        }
    }
    Ok(None)
}

fn deployed_curie_releases_in_namespace(output: &str, namespace: &str) -> Result<Vec<String>> {
    let mut names = Vec::new();
    for entry in helm_release_entries(output)? {
        if entry.get("namespace").and_then(|value| value.as_str()) != Some(namespace)
            || entry.get("status").and_then(|value| value.as_str()) != Some("deployed")
            || !entry
                .get("chart")
                .and_then(|value| value.as_str())
                .and_then(|chart| chart.strip_prefix("curie-"))
                .and_then(|version| version.as_bytes().first())
                .is_some_and(|digit| digit.is_ascii_digit())
        {
            continue;
        }
        let name = entry
            .get("name")
            .and_then(|value| value.as_str())
            .filter(|name| !name.is_empty())
            .context("malformed Helm release list JSON: deployed Curie release has no name")?;
        names.push(name.to_string());
    }
    names.sort();
    Ok(names)
}

/// Discover a Helm release's platform API key by reading it out of the chart
/// Secret (data key `apiKey`), whose name is discovered by label selector
/// rather than computed -- see [`release_secret_name`] -- decoded server-side
/// by kubectl's `base64decode` so the plaintext never lands in argv (#524). The
/// governance verbs use this so they authenticate against a REAL release whose
/// `api.apiKey` was randomized at `cluster up`, instead of silently sending the
/// dev sentinel `curie-dev-key` and 401-ing. An explicit `--api-key`/env still
/// wins (the caller only reaches here when neither was supplied). The value is
/// never printed — it flows straight into the `X-API-Key` header.
pub async fn discover_api_key(namespace: &str, release: &str) -> Result<String> {
    if let Some(api_key) = read_release_secret(namespace, release, "apiKey").await {
        return Ok(api_key);
    }

    let requested_cmd = OpsCommand::new(
        "helm",
        vec![
            plain("list"),
            plain("-n"),
            plain(namespace),
            plain("--all"),
            plain("-o"),
            plain("json"),
        ],
    );
    let (requested_ok, requested_output, requested_error) = run_capture(&requested_cmd)
        .await
        .map_err(|error| {
            api_key_state_err(
                namespace,
                release,
                format!("could not inspect Helm state for release {release} in namespace {namespace}: {error}"),
            )
        })?;
    if !requested_ok {
        return Err(api_key_state_err(
            namespace,
            release,
            format!(
                "could not inspect Helm state for release {release} in namespace {namespace}: {}",
                failure_reason(&requested_error)
            ),
        ));
    }
    let requested_status = helm_release_status(&requested_output, release).map_err(|error| {
        api_key_state_err(
            namespace,
            release,
            format!("could not inspect Helm state for release {release} in namespace {namespace}: {error}"),
        )
    })?;

    if requested_status
        .as_deref()
        .is_some_and(|status| status.eq_ignore_ascii_case("deployed"))
    {
        return Err(api_key_usage_err(format!(
            "release {release} in namespace {namespace} is deployed, but its chart Secret API key could not be read; \
             pass --api-key or set CURIE_API_KEY to the release's api.apiKey"
        )));
    }

    let all_cmd = OpsCommand::new(
        "helm",
        vec![
            plain("list"),
            plain("-A"),
            plain("--all"),
            plain("-o"),
            plain("json"),
        ],
    );
    let all_output = match run_capture(&all_cmd).await {
        Ok((true, output, _)) => Some(output),
        _ => None,
    };
    let deployed_alternate = all_output
        .as_deref()
        .and_then(|output| deployed_release_namespace(output, release, namespace).unwrap_or(None));

    let status_command =
        format!("`curie cluster status --namespace {namespace} --release {release}`");
    let (message, fix) = match (requested_status, deployed_alternate) {
        (Some(status), Some(alternate_namespace)) => (
            format!(
                "release {release} in namespace {namespace} is {status}, not deployed; a deployed release named {release} is available in namespace {alternate_namespace}. Inspect the failed release with {status_command} or retry this command with `--namespace {alternate_namespace}`"
            ),
            format!("retry this command with `--namespace {alternate_namespace}`"),
        ),
        (Some(status), None) => (
            format!(
                "release {release} in namespace {namespace} is {status}, not deployed; inspect its state with {status_command}"
            ),
            format!("run {status_command} and repair or redeploy the release"),
        ),
        (None, Some(alternate_namespace)) => (
            format!(
                "no release named {release} was found in namespace {namespace}; a deployed release with that name is available in namespace {alternate_namespace}. Retry this command with `--namespace {alternate_namespace}`"
            ),
            format!("retry this command with `--namespace {alternate_namespace}`"),
        ),
        (None, None) => {
            let candidates = all_output
                .as_deref()
                .and_then(|output| deployed_curie_releases_in_namespace(output, namespace).ok())
                .unwrap_or_default();
            match candidates.as_slice() {
                [] => {
                    let list_command = format!("`helm list -n {namespace}`");
                    (
                        format!(
                            "no deployed release named {release} was found in namespace {namespace}; inspect the target with {list_command}"
                        ),
                        format!("run {list_command} and deploy the release before retrying"),
                    )
                }
                [candidate] => (
                    format!(
                        "no deployed release named {release} was found in namespace {namespace}; the Curie release in that namespace is {candidate}. Retry this command with `--release {candidate}`"
                    ),
                    format!("retry this command with `--release {candidate}`"),
                ),
                _ => {
                    let names = candidates.join(", ");
                    (
                        format!(
                            "no deployed release named {release} was found in namespace {namespace}; the Curie releases in that namespace are {names}. Retry this command with `--release <one of: {names}>`"
                        ),
                        format!("retry this command with `--release <one of: {names}>`"),
                    )
                }
            }
        }
    };
    Err(crate::exit::CliError::usage(message).with_fix(fix).into())
}

#[cfg(test)]
mod api_key_discovery_tests {

    // --- #1030: the worker Deployment lookup ---------------------------------

    #[test]
    fn the_worker_selector_does_not_guess_the_deployment_name() {
        // The chart names it `{{ curie.fullname }}-worker`, which equals
        // `<release>-worker` only when the release name contains the chart name.
        // `acme-prod` renders `acme-prod-curie-worker`, and nameOverride moves it
        // again. Selecting on labels is what `release_secret_name` already does.
        let selector = worker_deployment_selector("acme-prod");
        assert!(selector.contains("app.kubernetes.io/instance=acme-prod"));
        assert!(selector.contains("app.kubernetes.io/component=worker"));
        assert!(
            !selector.contains("acme-prod-worker"),
            "the selector must not encode a guessed name: {selector}"
        );
    }

    #[test]
    fn parse_slack_api_base_cases() {
        let cases = [
            // The distinction that keeps #1030 from returning in another shape. A
            // kubectl failure is not evidence that the worker talks to real Slack, and
            // treating it as such posts a real token wherever real Slack is while the
            // worker edits through a proxy the CLI never saw.
            ("failed_lookup_empty", false, "", SlackApiBase::Unknown),
            (
                "failed_lookup_with_output",
                false,
                "https://proxy.example/api",
                SlackApiBase::Unknown,
            ),
            // The chart renders SLACK_API_BASE_URL only when worker.slackApiBaseUrl is
            // non-empty, so a clean empty result is the ordinary case, not a failure.
            ("empty_success", true, "", SlackApiBase::RealSlack),
            ("whitespace_success", true, "  \n ", SlackApiBase::RealSlack),
            (
                "configured_base_trimmed",
                true,
                "  https://proxy.example/api \n",
                SlackApiBase::Configured("https://proxy.example/api".to_string()),
            ),
            // Cannot happen in this chart today. If it ever does, picking one half is
            // exactly the ambiguity this issue is about, so say so instead.
            (
                "two_containers_reporting_a_base",
                true,
                "https://a/api\nhttps://b/api\n",
                SlackApiBase::Unknown,
            ),
        ];
        for (name, ok, stdout, expected) in cases {
            assert_eq!(parse_slack_api_base(ok, stdout), expected, "{name}");
        }
    }
    use super::*;

    struct EnvRestore {
        path: Option<std::ffi::OsString>,
        requested: Option<std::ffi::OsString>,
        requested_default: Option<std::ffi::OsString>,
        all: Option<std::ffi::OsString>,
        all_default: Option<std::ffi::OsString>,
        all_forbidden: Option<std::ffi::OsString>,
        log: Option<std::ffi::OsString>,
    }

    impl Drop for EnvRestore {
        fn drop(&mut self) {
            for (name, previous) in [
                ("PATH", &self.path),
                ("CURIE_TEST_HELM_REQUESTED", &self.requested),
                ("CURIE_TEST_HELM_REQUESTED_DEFAULT", &self.requested_default),
                ("CURIE_TEST_HELM_ALL", &self.all),
                ("CURIE_TEST_HELM_ALL_DEFAULT", &self.all_default),
                ("CURIE_TEST_HELM_ALL_FORBIDDEN", &self.all_forbidden),
                ("CURIE_TEST_HELM_LOG", &self.log),
            ] {
                match previous {
                    Some(value) => std::env::set_var(name, value),
                    None => std::env::remove_var(name),
                }
            }
        }
    }

    fn install_cluster_diagnosis_tools(tools: &std::path::Path) -> EnvRestore {
        crate::test_executable::install(
            &tools.join("kubectl"),
            r#"#!/bin/sh
case "$*" in
  *"get secret -l app.kubernetes.io/instance=curie"*)
    printf '%s\n' 'curie-secrets'
    ;;
  *"get secret curie-secrets"*)
    printf '%s\n' 'Error from server (NotFound): secrets "curie-secrets" not found' >&2
    exit 1
    ;;
  *)
    printf 'unexpected kubectl invocation: %s\n' "$*" >&2
    exit 64
    ;;
esac
"#,
        );
        crate::test_executable::install(
            &tools.join("helm"),
            r#"#!/bin/sh
printf '%s\n' "$*" >> "$CURIE_TEST_HELM_LOG"
case "$*" in
  *"list -n "*)
    case "$*" in
      *"--all"*) printf '%s\n' "$CURIE_TEST_HELM_REQUESTED" ;;
      *) printf '%s\n' "${CURIE_TEST_HELM_REQUESTED_DEFAULT:-$CURIE_TEST_HELM_REQUESTED}" ;;
    esac
    ;;
  *)
    if [ "${CURIE_TEST_HELM_ALL_FORBIDDEN:-}" = 1 ]; then
      printf '%s\n' 'forbidden: cannot list releases across namespaces' >&2
      exit 1
    fi
    case "$*" in
      *"--all"*) printf '%s\n' "$CURIE_TEST_HELM_ALL" ;;
      *) printf '%s\n' "${CURIE_TEST_HELM_ALL_DEFAULT:-$CURIE_TEST_HELM_ALL}" ;;
    esac
    ;;
esac
"#,
        );

        let restore = EnvRestore {
            path: std::env::var_os("PATH"),
            requested: std::env::var_os("CURIE_TEST_HELM_REQUESTED"),
            requested_default: std::env::var_os("CURIE_TEST_HELM_REQUESTED_DEFAULT"),
            all: std::env::var_os("CURIE_TEST_HELM_ALL"),
            all_default: std::env::var_os("CURIE_TEST_HELM_ALL_DEFAULT"),
            all_forbidden: std::env::var_os("CURIE_TEST_HELM_ALL_FORBIDDEN"),
            log: std::env::var_os("CURIE_TEST_HELM_LOG"),
        };
        let mut path = vec![tools.to_path_buf()];
        path.extend(std::env::split_paths(
            &std::env::var_os("PATH").unwrap_or_default(),
        ));
        std::env::set_var("PATH", std::env::join_paths(path).expect("join test PATH"));
        restore
    }

    fn assert_state_was_read(log: &std::path::Path) {
        let invocations = std::fs::read_to_string(log).expect("read Helm invocation log");
        assert!(
            invocations
                .lines()
                .any(|line| line == "list -n curie --all -o json"),
            "the requested release state was not read: {invocations}"
        );
        assert!(
            invocations
                .lines()
                .any(|line| line == "list -A --all -o json"),
            "the all namespace release state was not read: {invocations}"
        );
    }

    async fn discover_release_in_namespace_error(
        requested: &str,
        all: &str,
        all_forbidden: bool,
    ) -> anyhow::Error {
        let _lock = crate::PROCESS_ENV_LOCK.lock().await;
        let tools = tempfile::tempdir().expect("create fake cluster tools");
        let _restore = install_cluster_diagnosis_tools(tools.path());
        let log = tools.path().join("helm.log");
        std::env::set_var("CURIE_TEST_HELM_LOG", &log);
        std::env::set_var("CURIE_TEST_HELM_REQUESTED", requested);
        std::env::set_var("CURIE_TEST_HELM_REQUESTED_DEFAULT", "[]");
        std::env::set_var("CURIE_TEST_HELM_ALL", all);
        std::env::set_var("CURIE_TEST_HELM_ALL_DEFAULT", "[]");
        std::env::set_var(
            "CURIE_TEST_HELM_ALL_FORBIDDEN",
            if all_forbidden { "1" } else { "0" },
        );

        let error = discover_api_key("demo", "curie")
            .await
            .expect_err("release advice must not adopt a different release or yield an API key");
        let invocations = std::fs::read_to_string(log).expect("read Helm invocation log");
        assert_eq!(
            invocations.lines().collect::<Vec<_>>(),
            ["list -n demo --all -o json", "list -A --all -o json"],
            "release diagnosis must read pending states and reuse the all-namespace listing"
        );
        error
    }

    fn assert_release_in_namespace_guidance(
        error: &anyhow::Error,
        expected_message: &str,
        expected_fix: &str,
    ) {
        assert_eq!(error.to_string(), expected_message);
        let (class, fix) = crate::exit::classify(error);
        assert_eq!(class, crate::exit::ExitClass::Usage);
        assert_eq!(fix.as_deref(), Some(expected_fix));
        assert_eq!(
            crate::exit::error_json(error),
            serde_json::json!({"error": expected_message, "fix": expected_fix})
        );
    }

    fn assert_release_in_namespace_listing_fallback(error: &anyhow::Error) {
        let message = error.to_string();
        let (class, fix) = crate::exit::classify(error);
        assert_eq!(class, crate::exit::ExitClass::Usage);
        assert!(
            message.starts_with("no deployed release named curie was found in namespace demo;"),
            "missing release diagnosis was lost: {message}"
        );
        assert!(
            message.contains("`helm list -n demo`"),
            "missing namespace listing advice: {message}"
        );
        let fix = fix.expect("missing structured namespace listing fix");
        assert!(
            fix.contains("`helm list -n demo`"),
            "the structured fix must inspect the namespace: {fix}"
        );
        for advice in [&message, &fix] {
            assert!(
                !advice.contains("curie cluster status")
                    && !advice.contains("--release")
                    && !advice.contains("--api-key")
                    && !advice.contains("CURIE_API_KEY"),
                "missing release advice guessed a target or offered a key remedy: {advice}"
            );
        }
        assert_eq!(
            crate::exit::error_json(error),
            serde_json::json!({"error": message, "fix": fix})
        );
    }

    // Observed with Helm v3.16.4: `helm list -n demo --all -o json` returned an array
    // with name="demo", namespace="demo", chart="curie-0.13.0", and status="deployed";
    // status was also observed as "pending-upgrade" during upgrade.
    #[tokio::test]
    async fn release_in_namespace_names_the_only_deployed_curie_release() {
        let listing =
            r#"[{"name":"demo","namespace":"demo","status":"deployed","chart":"curie-0.13.0"}]"#;
        let error = discover_release_in_namespace_error(listing, listing, false).await;

        assert_release_in_namespace_guidance(
            &error,
            "no deployed release named curie was found in namespace demo; the Curie release in that namespace is demo. Retry this command with `--release demo`",
            "retry this command with `--release demo`",
        );
    }

    #[tokio::test]
    async fn release_in_namespace_sorts_multiple_candidates_and_ignores_other_charts() {
        let listing = r#"[
            {"name":"zeta","namespace":"demo","status":"deployed","chart":"curie-0.13.0"},
            {"name":"cache","namespace":"demo","status":"deployed","chart":"valkey-1.0.0"},
            {"name":"alpha","namespace":"demo","status":"deployed","chart":"curie-1.2.3"}
        ]"#;
        let error = discover_release_in_namespace_error(listing, listing, false).await;
        let message = error.to_string();

        assert!(
            message.starts_with("no deployed release named curie was found in namespace demo;"),
            "missing release diagnosis was lost: {message}"
        );
        assert!(
            message.contains("alpha, zeta"),
            "candidate names must be sorted and comma-separated: {message}"
        );
        assert!(
            message.contains("`--release <one of: alpha, zeta>`"),
            "multiple candidates need an explicit choice: {message}"
        );
        assert!(
            !message.contains("cache"),
            "an unrelated chart was offered as a Curie release: {message}"
        );
        assert_release_in_namespace_guidance(
            &error,
            &message,
            "retry this command with `--release <one of: alpha, zeta>`",
        );
    }

    #[tokio::test]
    async fn release_in_namespace_rejects_non_candidates() {
        for (name, namespace, chart, status) in [
            ("unrelated", "demo", "valkey-1.0.0", "deployed"),
            ("addon", "demo", "curie-addon-0.13.0", "deployed"),
            ("prefixed-version", "demo", "curie-v0.13.0", "deployed"),
            ("empty-suffix", "demo", "curie-", "deployed"),
            ("bare-chart", "demo", "curie", "deployed"),
            ("other-namespace", "other", "curie-0.13.0", "deployed"),
            ("failed-release", "demo", "curie-0.13.0", "failed"),
            ("pending-release", "demo", "curie-0.13.0", "pending-upgrade"),
        ] {
            let listing = serde_json::json!([{
                "name": name,
                "namespace": namespace,
                "chart": chart,
                "status": status,
            }])
            .to_string();
            let requested = if namespace == "demo" { &listing } else { "[]" };
            let error = discover_release_in_namespace_error(requested, &listing, false).await;

            assert_release_in_namespace_listing_fallback(&error);
        }
    }

    #[tokio::test]
    async fn release_in_namespace_falls_back_when_listing_is_empty_malformed_or_failed() {
        for (listing, all_forbidden) in [
            ("[]", false),
            ("", false),
            ("not-json", false),
            ("{}", false),
            (
                r#"[{"name":"demo","namespace":"demo","status":"deployed","chart":"curie-0.13.0"}]"#,
                true,
            ),
        ] {
            let error = discover_release_in_namespace_error("[]", listing, all_forbidden).await;

            assert_release_in_namespace_listing_fallback(&error);
        }
    }

    #[tokio::test]
    async fn release_in_namespace_preserves_alternate_namespace_precedence() {
        let requested =
            r#"[{"name":"demo","namespace":"demo","status":"deployed","chart":"curie-0.13.0"}]"#;
        let all = r#"[
            {"name":"demo","namespace":"demo","status":"deployed","chart":"curie-0.13.0"},
            {"name":"curie","namespace":"healthy","status":"deployed","chart":"curie-0.13.0"}
        ]"#;
        let error = discover_release_in_namespace_error(requested, all, false).await;

        assert_release_in_namespace_guidance(
            &error,
            "no release named curie was found in namespace demo; a deployed release with that name is available in namespace healthy. Retry this command with `--namespace healthy`",
            "retry this command with `--namespace healthy`",
        );
    }

    #[tokio::test]
    async fn release_in_namespace_preserves_failed_release_alternate_namespace_precedence() {
        let requested = r#"[
            {"name":"curie","namespace":"demo","status":"failed","chart":"curie-0.13.0"},
            {"name":"demo","namespace":"demo","status":"deployed","chart":"curie-0.13.0"}
        ]"#;
        let all = r#"[
            {"name":"curie","namespace":"demo","status":"failed","chart":"curie-0.13.0"},
            {"name":"demo","namespace":"demo","status":"deployed","chart":"curie-0.13.0"},
            {"name":"curie","namespace":"healthy","status":"deployed","chart":"curie-0.13.0"}
        ]"#;
        let error = discover_release_in_namespace_error(requested, all, false).await;

        assert_release_in_namespace_guidance(
            &error,
            "release curie in namespace demo is failed, not deployed; a deployed release named curie is available in namespace healthy. Inspect the failed release with `curie cluster status --namespace demo --release curie` or retry this command with `--namespace healthy`",
            "retry this command with `--namespace healthy`",
        );
    }

    #[tokio::test]
    async fn release_in_namespace_preserves_requested_failed_and_pending_states() {
        for status in [
            "failed",
            "pending-install",
            "pending-upgrade",
            "pending-rollback",
        ] {
            let listing = serde_json::json!([
                {"name":"curie","namespace":"demo","status":status,"chart":"curie-0.13.0"},
                {"name":"demo","namespace":"demo","status":"deployed","chart":"curie-0.13.0"},
            ])
            .to_string();
            let error = discover_release_in_namespace_error(&listing, &listing, false).await;

            assert_release_in_namespace_guidance(
                &error,
                &format!(
                    "release curie in namespace demo is {status}, not deployed; inspect its state with `curie cluster status --namespace demo --release curie`"
                ),
                "run `curie cluster status --namespace demo --release curie` and repair or redeploy the release",
            );
        }
    }

    #[tokio::test]
    async fn api_key_failure_names_a_deployed_same_name_release_in_another_namespace() {
        let _lock = crate::PROCESS_ENV_LOCK.lock().await;
        let tools = tempfile::tempdir().expect("create fake cluster tools");
        let _restore = install_cluster_diagnosis_tools(tools.path());
        let log = tools.path().join("helm.log");
        std::env::set_var("CURIE_TEST_HELM_LOG", &log);
        std::env::set_var(
            "CURIE_TEST_HELM_REQUESTED",
            r#"[{"name":"curie","namespace":"curie","status":"failed"}]"#,
        );
        std::env::set_var(
            "CURIE_TEST_HELM_ALL",
            r#"[{"name":"curie","namespace":"curie","status":"failed"},{"name":"curie","namespace":"healthy","status":"deployed"}]"#,
        );

        let error = discover_api_key("curie", "curie")
            .await
            .expect_err("an unreadable secret must not yield an API key");
        let message = error.to_string();

        assert_eq!(
            crate::exit::classify(&error).0,
            crate::exit::ExitClass::Usage,
            "release state guidance must preserve the command's usage exit"
        );
        assert!(
            message.contains("failed"),
            "missing requested state: {message}"
        );
        assert!(
            message.contains("healthy"),
            "missing deployed alternate namespace: {message}"
        );
        assert!(
            !message.contains("--api-key") && !message.contains("CURIE_API_KEY"),
            "a failed release cannot be repaired by supplying its key: {message}"
        );
        assert_state_was_read(&log);
    }

    #[tokio::test]
    async fn api_key_failure_without_a_deployed_alternate_does_not_offer_a_key_remedy() {
        let _lock = crate::PROCESS_ENV_LOCK.lock().await;
        let tools = tempfile::tempdir().expect("create fake cluster tools");
        let _restore = install_cluster_diagnosis_tools(tools.path());
        let log = tools.path().join("helm.log");
        std::env::set_var("CURIE_TEST_HELM_LOG", &log);
        std::env::set_var(
            "CURIE_TEST_HELM_REQUESTED",
            r#"[{"name":"curie","namespace":"curie","status":"failed"}]"#,
        );
        std::env::set_var(
            "CURIE_TEST_HELM_ALL",
            r#"[{"name":"curie","namespace":"curie","status":"failed"}]"#,
        );

        let error = discover_api_key("curie", "curie")
            .await
            .expect_err("a failed release with no healthy alternate must fail");
        let message = error.to_string();

        assert!(
            message.contains("failed"),
            "missing requested state: {message}"
        );
        assert!(
            !message.contains("--api-key") && !message.contains("CURIE_API_KEY"),
            "a failed release cannot be repaired by supplying its key: {message}"
        );
        assert_state_was_read(&log);
    }

    #[tokio::test]
    async fn deployed_release_key_failure_does_not_require_all_namespace_access() {
        let _lock = crate::PROCESS_ENV_LOCK.lock().await;
        let tools = tempfile::tempdir().expect("create fake cluster tools");
        let _restore = install_cluster_diagnosis_tools(tools.path());
        let log = tools.path().join("helm.log");
        std::env::set_var("CURIE_TEST_HELM_LOG", &log);
        std::env::set_var(
            "CURIE_TEST_HELM_REQUESTED",
            r#"[{"name":"curie","namespace":"curie","status":"deployed"}]"#,
        );
        std::env::set_var("CURIE_TEST_HELM_ALL", "[]");

        let error = discover_api_key("curie", "curie")
            .await
            .expect_err("an unreadable secret must not yield an API key");
        let message = error.to_string();

        assert_eq!(
            crate::exit::classify(&error).0,
            crate::exit::ExitClass::Usage,
            "a missing deployed release key remains a usage error"
        );
        assert!(
            message.contains("--api-key"),
            "missing flag remedy: {message}"
        );
        assert!(
            message.contains("CURIE_API_KEY"),
            "missing environment remedy: {message}"
        );

        let invocations = std::fs::read_to_string(&log).expect("read Helm invocation log");
        assert!(
            invocations
                .lines()
                .any(|line| line == "list -n curie --all -o json"),
            "the requested release state was not read: {invocations}"
        );
        assert!(
            !invocations
                .lines()
                .any(|line| line == "list -A --all -o json"),
            "cluster wide Helm access is forbidden once the requested release is deployed: {invocations}"
        );
    }

    #[tokio::test]
    async fn pending_upgrade_is_read_instead_of_reported_as_a_missing_release() {
        let _lock = crate::PROCESS_ENV_LOCK.lock().await;
        let tools = tempfile::tempdir().expect("create fake cluster tools");
        let _restore = install_cluster_diagnosis_tools(tools.path());
        let log = tools.path().join("helm.log");
        std::env::set_var("CURIE_TEST_HELM_LOG", &log);
        std::env::set_var(
            "CURIE_TEST_HELM_REQUESTED",
            r#"[{"name":"curie","namespace":"curie","status":"pending-upgrade"}]"#,
        );
        std::env::set_var("CURIE_TEST_HELM_REQUESTED_DEFAULT", "[]");
        std::env::set_var(
            "CURIE_TEST_HELM_ALL",
            r#"[{"name":"curie","namespace":"curie","status":"pending-upgrade"}]"#,
        );
        std::env::set_var("CURIE_TEST_HELM_ALL_DEFAULT", "[]");

        let error = discover_api_key("curie", "curie")
            .await
            .expect_err("a pending release must not yield an API key");
        let message = error.to_string();

        assert!(
            message.contains("pending-upgrade"),
            "pending Helm state was hidden: {message}"
        );
        assert!(
            !message.contains("no deployed release named")
                && !message.contains("deploy the release"),
            "pending state was mistaken for a missing release: {message}"
        );
        assert!(
            !message.contains("--api-key") && !message.contains("CURIE_API_KEY"),
            "a pending release cannot be repaired by configuring its key: {message}"
        );
        assert_state_was_read(&log);
    }

    #[tokio::test]
    async fn failed_release_state_survives_a_forbidden_all_namespace_scan() {
        let _lock = crate::PROCESS_ENV_LOCK.lock().await;
        let tools = tempfile::tempdir().expect("create fake cluster tools");
        let _restore = install_cluster_diagnosis_tools(tools.path());
        let log = tools.path().join("helm.log");
        std::env::set_var("CURIE_TEST_HELM_LOG", &log);
        std::env::set_var(
            "CURIE_TEST_HELM_REQUESTED",
            r#"[{"name":"curie","namespace":"curie","status":"failed"}]"#,
        );
        std::env::set_var("CURIE_TEST_HELM_ALL", "[]");
        std::env::set_var("CURIE_TEST_HELM_ALL_FORBIDDEN", "1");

        let error = discover_api_key("curie", "curie")
            .await
            .expect_err("a failed release must not yield an API key");
        let message = error.to_string();
        let (class, fix) = crate::exit::classify(&error);

        assert_eq!(class, crate::exit::ExitClass::Usage);
        assert!(
            message.contains("failed"),
            "known requested release state was discarded: {message}"
        );
        assert!(
            !message.contains("could not inspect Helm state across namespaces"),
            "the optional namespace scan replaced known state: {message}"
        );
        assert!(
            !message.contains("--api-key") && !message.contains("CURIE_API_KEY"),
            "a failed release cannot be repaired by configuring its key: {message}"
        );
        assert!(
            fix.as_deref()
                .is_some_and(|guidance| guidance.contains("curie cluster status")),
            "missing cluster status guidance: {fix:?}"
        );
    }
}

/// A usage error (exit 2) whose fix hint points the operator at
/// `--valkey-password`, the escape hatch when the release's Valkey password
/// cannot be read from its Secret.
fn valkey_password_usage_err(msg: impl Into<String>) -> anyhow::Error {
    crate::exit::CliError::usage(msg)
        .with_fix("pass --valkey-password")
        .into()
}

/// Discover a Helm release's Valkey password from the same chart Secret
/// (name discovered by label selector -- see [`release_secret_name`] -- data
/// key `valkeyPassword`). `cluster message` enqueues
/// onto the release's Valkey, whose password `cluster up` randomizes, so without
/// this the dev sentinel `valkeypass` reaches a strong-secrets install and the
/// connection fails authentication (#786). An explicit
/// `--valkey-password`/`CURIE_VALKEY_PASSWORD` still wins (the caller only
/// reaches here when neither was supplied); the value is never printed.
pub async fn discover_valkey_password(namespace: &str, release: &str) -> Result<String> {
    read_release_secret(namespace, release, "valkeyPassword")
        .await
        .ok_or_else(|| {
            valkey_password_usage_err(format!(
                "could not read the Valkey password from the chart Secret for release {release} in namespace \
                 {namespace}; pass --valkey-password or set CURIE_VALKEY_PASSWORD to the \
                 release's valkey.password"
            ))
        })
}

/// A usage error whose fix hint points at the Slack bot-token escape hatch.
fn slack_bot_token_usage_err(msg: impl Into<String>) -> anyhow::Error {
    crate::exit::CliError::usage(msg)
        .with_fix("set CURIE_SLACK_BOT_TOKEN, or connect the workspace with `curie cluster comms --slack`")
        .into()
}

/// Discover a Helm release's Slack bot token from the chart Secret
/// (name discovered by label selector -- see [`release_secret_name`] -- data
/// key `slackBotToken`), or from the operator's own
/// `dispatcher.slack.botTokenExistingSecret` when one is configured (#1759).
/// In connected mode `cluster message` posts a real placeholder to the
/// workspace with this token so the approval card and resumed reply ride the
/// connected transport, instead of the throwaway stub (#770/ADR-0078). Only
/// reached when the release's dispatcher Deployment is present (a workspace IS
/// connected), so the token is expected to be set; an empty or unreadable
/// value is an actionable error. The value is never printed -- it flows only
/// into the `chat.postMessage` auth header.
pub async fn discover_slack_bot_token(namespace: &str, release: &str) -> Result<String> {
    read_direct_passthrough_secret(
        namespace,
        release,
        "slackBotToken",
        "dispatcher.slack.botTokenExistingSecret",
        "dispatcher.slack.botTokenExistingSecretKey",
    )
    .await
    .filter(|token| !token.is_empty())
    .ok_or_else(|| {
            slack_bot_token_usage_err(format!(
                "could not read a Slack bot token from the chart Secret for release {release} in namespace \
                 {namespace}; the workspace may not be connected (run `curie cluster comms \
                 --slack`), or set CURIE_SLACK_BOT_TOKEN"
            ))
        })
}

/// What a Slack API base lookup found for a release.
///
/// The three outcomes are deliberately distinct because they demand different
/// behavior, and collapsing them is how #1030 could come back wearing a different
/// hat. "Configured nothing" is the ordinary case and means real Slack. "Could not
/// look" is not evidence of anything and must not be read as the ordinary case,
/// because the CLI would then post a real token wherever real Slack is while the
/// worker edits through a proxy the CLI never saw.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SlackApiBase {
    /// The worker renders `SLACK_API_BASE_URL` with this value.
    Configured(String),
    /// The worker renders no `SLACK_API_BASE_URL`, so it talks to real Slack.
    RealSlack,
    /// The lookup itself could not run or could not find the worker.
    Unknown,
}

/// The label selector that finds a release's worker Deployment whatever it is named.
///
/// The name is `{{ include "curie.fullname" . }}-worker`, which equals
/// `<release>-worker` only when the release name happens to contain the chart
/// name. A release named `acme-prod` renders `acme-prod-curie-worker`, and
/// `nameOverride`/`fullnameOverride` move it again. Guessing the name is the
/// defect `release_secret_name` already avoids by selecting on labels, and this
/// selects the same way for the same reason.
pub fn worker_deployment_selector(release: &str) -> String {
    component_selector(release, "worker")
}

/// The label pair that finds one component of a release whatever it is named.
///
/// `curie.selectorLabels` (`charts/curie/templates/_helpers.tpl:40-44`) emits
/// `app.kubernetes.io/instance: {{ .Release.Name }}` and
/// `app.kubernetes.io/component: {{ .component }}` and reads NEITHER
/// `nameOverride` nor `fullnameOverride`, so these labels are stable on exactly
/// the installs whose rendered NAMES are not. One spelling, because three
/// hand-built copies of the same pair is three places for it to drift from the
/// chart.
///
/// Not the shape [`release_secret_name`] uses: that one deliberately selects on
/// `instance` alone and filters by name suffix, because the chart Secret
/// carries no component label.
pub(super) fn component_selector(release: &str, component: &str) -> String {
    format!("app.kubernetes.io/instance={release},app.kubernetes.io/component={component}")
}

/// Parse `kubectl get deployment -o jsonpath=...` output into an outcome.
///
/// Pure, so every branch is unit-testable without a cluster. `ok=false` is the
/// case that must not read as "nothing configured": see [`SlackApiBase`].
fn parse_slack_api_base(ok: bool, out: &str) -> SlackApiBase {
    if !ok {
        return SlackApiBase::Unknown;
    }
    let value = out.trim();
    if value.is_empty() {
        return SlackApiBase::RealSlack;
    }
    // The jsonpath ranges over containers, so two containers each rendering the
    // var would concatenate. That cannot happen in this chart (the worker
    // Deployment has one container), and if it ever does, guessing which half is
    // the base is exactly the ambiguity this issue is about.
    if value.lines().count() > 1 {
        return SlackApiBase::Unknown;
    }
    SlackApiBase::Configured(value.to_string())
}

/// The Slack API base the release's own channel gateway is configured with.
///
/// Read from the SAME release the bot token is read from (#1030). The base used to
/// come from `SLACK_API_BASE_URL` in the CLI's own process environment while the
/// token came from the release Secret, so a developer with a stub URL exported
/// from earlier testing sent a production workspace token to their local stub.
/// The two halves now share one source.
pub async fn discover_slack_api_base_url(namespace: &str, release: &str) -> SlackApiBase {
    let cmd = OpsCommand::new(
        "kubectl",
        vec![
            plain("-n"),
            plain(namespace),
            plain("get"),
            plain("deployment"),
            plain("-l"),
            plain(component_selector(release, "channel-gateway")),
            plain("-o"),
            plain(
                "jsonpath={range .items[*]}gateway{\"\\n\"}{range .spec.template.spec.containers[*]}                 {.env[?(@.name=='SLACK_API_BASE_URL')].value}{\"\\n\"}{end}{end}",
            ),
        ],
    );
    match run_capture(&cmd).await {
        Ok((ok, out, _)) => {
            if !ok || out.lines().filter(|line| *line == "gateway").count() != 1 {
                return SlackApiBase::Unknown;
            }
            match out.strip_prefix("gateway\n") {
                Some(value) => parse_slack_api_base(true, value),
                None => SlackApiBase::Unknown,
            }
        }
        Err(_) => SlackApiBase::Unknown,
    }
}

/// Whether the release's dispatcher Deployment exists in `namespace` -- i.e. a
/// real Slack workspace is connected (via `curie cluster comms --slack`). In
/// that case `cluster message` posts a real placeholder and routes the approval
/// card + resumed reply over that connected transport rather than a throwaway
/// stub (#770/ADR-0078). A kubectl failure (cluster unreachable, no such
/// namespace) reads as NOT connected, so the caller safely falls back to the
/// stub path instead of failing the whole command. `--ignore-not-found` makes an
/// absent Deployment an empty success, so "connected" is exactly "non-empty
/// output on a zero exit".
pub async fn dispatcher_connected(namespace: &str, release: &str) -> bool {
    // The chart renders `{{ curie.fullname }}-dispatcher`, so the name must be
    // resolved and not computed from the release. `--ignore-not-found` turns a
    // wrong name into a confident empty success, which reads as "no workspace
    // connected" -- a silent wrong answer rather than a visible failure (#1533).
    let fullname = release_fullname(namespace, release).await;
    let dispatcher = fullname.resource("dispatcher");
    let cmd = OpsCommand::new(
        "kubectl",
        vec![
            plain("-n"),
            plain(namespace),
            plain("get"),
            plain("deployment"),
            plain(&dispatcher),
            plain("--ignore-not-found"),
            plain("-o"),
            plain("name"),
        ],
    );
    match run_capture(&cmd).await {
        Ok((true, out, _)) => !out.trim().is_empty(),
        // A probe that could not run is NOT evidence of "no workspace connected"
        // (#957 mode C). Silently downgrading to the stub path here means the
        // operator asked for the connected mode, got the other one, and was told
        // nothing. Still fall back -- the stub path is the safe direction, and
        // failing the command on a flaky kubectl would be worse -- but say so.
        Ok((false, _, err)) => {
            crate::ui::ui().warn(&format!(
                "could not determine whether a Slack workspace is connected \
                 (kubectl probe for {dispatcher} failed: {}); assuming \
                 NOT connected and using the local reply stub",
                err.trim().lines().next().unwrap_or("no stderr")
            ));
            false
        }
        Err(exc) => {
            crate::ui::ui().warn(&format!(
                "could not determine whether a Slack workspace is connected \
                 ({exc}); assuming NOT connected and using the local reply stub"
            ));
            false
        }
    }
}

/// The name of the release's chart Secret, discovered rather than computed.
///
/// It was computed as `<release>-secrets`, which is only right when the release
/// name happens to contain the chart name. The chart uses helm's standard
/// `fullname`, so a default install renders `<release>-curie-secrets` and every
/// read silently found nothing. It went unnoticed because the installs that
/// exercise these paths set `nameOverride` to the release name, which collapses
/// the two forms.
///
/// Discovered because it cannot be computed from what the CLI knows: both
/// `nameOverride` and `fullnameOverride` change the answer, and neither is
/// visible from the release name alone. Selecting on the instance label works
/// whatever the operator set.
///
/// The `-connector-secrets` exclusion is load-bearing: per-agent connector
/// Secrets carry the same release labels, and one of those would be a
/// confidently wrong answer rather than an empty one.
async fn release_secret_name(namespace: &str, release: &str) -> Option<String> {
    let cmd = OpsCommand::new(
        "kubectl",
        vec![
            plain("-n"),
            plain(namespace),
            plain("get"),
            plain("secret"),
            plain("-l"),
            plain(format!("app.kubernetes.io/instance={release}")),
            plain("-o"),
            plain("jsonpath={range .items[*]}{.metadata.name}{\"\\n\"}{end}"),
        ],
    );
    let (ok, out, _err) = run_capture(&cmd).await.ok()?;
    if !ok {
        return None;
    }
    pick_release_secret(&out)
}

/// The chart Secret among a release's Secrets, or `None` if it is not there.
///
/// Pure, so the selection rule is testable without a cluster -- which is how
/// the `-connector-secrets` collision was caught before it could pick one.
pub fn pick_release_secret(names: &str) -> Option<String> {
    names
        .lines()
        .map(str::trim)
        .filter(|n| !n.is_empty())
        .find(|n| n.ends_with("-secrets") && !n.ends_with("-connector-secrets"))
        .map(str::to_string)
}

/// The chart Secret's name, falling back to the chart's own naming rule.
///
/// A caller that must NAME the Secret (rather than read through it) still needs
/// a string when the cluster is unreachable -- a `--dry-run` plan, for
/// instance. That fallback used to be `format!("{release}-secrets")`, the raw
/// chart-resource form this sweep exists to delete: for an ordinary `platform`
/// install the chart renders `platform-curie-secrets`, so a transient discovery
/// failure had `migrate-store` stage a pod against a Secret that does not
/// exist. It now goes through [`chart_fullname`], which is the chart's
/// no-override rule and byte-identical for the default `curie` release.
///
/// Only the FALLBACK changed. Live discovery still selects on the instance
/// label alone and filters by suffix afterwards ([`pick_release_secret`]),
/// which is what makes it correct under `nameOverride`/`fullnameOverride`.
pub async fn release_secret_name_or_default(namespace: &str, release: &str) -> String {
    release_secret_name(namespace, release)
        .await
        .unwrap_or_else(|| chart_fullname(release).resource("secrets"))
}

#[cfg(test)]
mod release_secret_name_tests {
    use super::*;

    /// The bug: `<release>-secrets` is only right when the release name
    /// contains the chart name. A default install renders
    /// `<release>-curie-secrets`, and every read silently found nothing.
    #[test]
    fn pick_release_secret_cases() {
        let cases = [
            (
                "default_install",
                "t-curie-secrets\nsh.helm.release.v1.t.v1\n",
                Some("t-curie-secrets"),
            ),
            // The shape that hid the bug: with `nameOverride` equal to the release
            // name, both forms collapse to the same string.
            ("name_override_install", "acme-bot-secrets\n", Some("acme-bot-secrets")),
            // The collision the exclusion exists for. Per-agent connector Secrets
            // carry the same release labels, so without it the selector could return
            // one -- a confidently WRONG answer, which is worse than an empty one.
            (
                "connector_secret_never_mistaken",
                "acme-bot-acme-bot-connector-secrets\n                      acme-bot-acme-dev-connector-secrets\n                      acme-bot-secrets\n",
                Some("acme-bot-secrets"),
            ),
            // Ordering must not decide it: the connector Secret sorting first is the
            // realistic case, since kubectl lists alphabetically.
            (
                "ordering_does_not_change_the_answer",
                "a-connector-secrets\nz-curie-secrets\n",
                Some("z-curie-secrets"),
            ),
            // An absent release must yield nothing, not a guess. The callers turn
            // `None` into an actionable error naming their escape-hatch flag.
            ("empty_listing", "", None),
            ("helm_release_only", "sh.helm.release.v1.t.v1\n", None),
            ("connector_only", "only-connector-secrets\n", None),
        ];
        for (name, listed, expected) in cases {
            assert_eq!(
                pick_release_secret(listed),
                expected.map(String::from),
                "{name}"
            );
        }
    }
}

/// A release's rendered `curie.fullname` -- the prefix every Curie-owned object
/// in the chart is named from.
///
/// A newtype rather than a bare `String` on purpose. Every affected call site
/// used to build `format!("{release}-{component}")` from a raw release name, so
/// a `&str` parameter merely RENAMED to `fullname` would still compile when a
/// caller passed the release name -- the original defect, type-checked as
/// correct. This value is constructible only by [`chart_fullname`] and
/// [`release_fullname`], so a raw release name cannot reach a resource name at
/// all, and the compiler finds every site that has not been routed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReleaseFullname(String);

impl ReleaseFullname {
    /// The chart's name for one of the release's components:
    /// `{{ include "curie.fullname" . }}-<component>`
    /// (`charts/curie/templates/_helpers.tpl:16-26`).
    ///
    /// The suffix is appended AFTER the fullname's own `trunc 63`, exactly as
    /// the chart templates do, so a rendered object name can legitimately
    /// exceed 63 characters. Truncating the joined string instead would name an
    /// object helm never created; `truncation_happens_before_the_component_suffix`
    /// pins the ordering.
    pub fn resource(&self, component: &str) -> String {
        format!("{}-{component}", self.0)
    }

    /// The fullname itself, for a caller that needs the prefix rather than a
    /// component's name.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// The chart's `curie.fullname` computed from the release name alone.
///
/// **Offline fallback only.** This is the chart's NO-OVERRIDE path
/// (`charts/curie/templates/_helpers.tpl:16-26`):
///
/// ```text
/// fullnameOverride                 if set
/// .Release.Name                    if it contains the chart name
/// "{.Release.Name}-curie"          otherwise
///                                  ... then | trunc 63 | trimSuffix "-"
/// ```
///
/// It cannot see `nameOverride` or `fullnameOverride`, and both move the
/// rendered name somewhere this rule computes WRONGLY: `helm template platform
/// charts/curie --set fullnameOverride=platform` renders `platform-api` while
/// this rule says `platform-curie-api`. So a live path calls
/// [`release_fullname`], which asks the cluster and only falls back here when
/// the cluster cannot answer (`--dry-run`, no kubectl, no release yet).
/// `cli/tests/chart_fullname_parity.rs` pins both the rule and its limit
/// against the chart's own render.
pub fn chart_fullname(release: &str) -> ReleaseFullname {
    ReleaseFullname(release_fullname_from_values(
        release,
        &serde_json::Value::Null,
    ))
}

/// The chart's `curie.fullname` (charts/curie/templates/_helpers.tpl) for
/// `release` under `values`, the document Apply hands Helm (#4321). A nonempty
/// `fullnameOverride` wins; otherwise the name is `nameOverride` or `curie`,
/// and a release already containing it is used as is. Both branches then
/// `trunc 63 | trimSuffix "-"`, which removes exactly one trailing dash.
pub(crate) fn release_fullname_from_values(release: &str, values: &serde_json::Value) -> String {
    const CHART_NAME: &str = "curie";

    let nonempty = |key: &str| {
        values
            .get(key)
            .and_then(|value| value.as_str())
            .filter(|value| !value.is_empty())
    };
    let fullname = match nonempty("fullnameOverride") {
        Some(over) => over.to_string(),
        None => {
            let name = nonempty("nameOverride").unwrap_or(CHART_NAME);
            if release.contains(name) {
                release.to_string()
            } else {
                format!("{release}-{name}")
            }
        }
    };
    // `trunc 63` first, then `trimSuffix "-"`, with sprig's exact semantics:
    // `trimSuffix` removes EXACTLY ONE trailing dash where
    // `str::trim_end_matches('-')` removes all of them. Confirmed against the
    // chart rather than against a reading of sprig -- `--set
    // fullnameOverride=<61 a's>--<10 z's>` renders the api Service as
    // `<61 a's>--api`, so one dash survives for the component suffix to join to.
    let truncated: String = fullname.chars().take(63).collect();
    truncated
        .strip_suffix('-')
        .unwrap_or(truncated.as_str())
        .to_string()
}

/// The fullname a `--dry-run` plan prints, plus the caveat that goes with it.
///
/// A dry run makes no cluster call, so the release's rendered name cannot be
/// discovered and [`chart_fullname`]'s no-override rule is the honest best
/// guess. Every dry-run branch owes the reader the same caveat, so the note
/// lives with the value rather than being restated at each verb.
pub(super) fn dry_run_fullname(release: &str) -> ReleaseFullname {
    let fullname = chart_fullname(release);
    crate::ui::ui().note(&format!(
        "dry run: service names assume the chart's default naming ({}); an install \
         using nameOverride/fullnameOverride renders them differently",
        fullname.resource("<component>")
    ));
    fullname
}

#[cfg(test)]
mod chart_fullname_tests {
    use super::*;

    /// Every component the CLI derives from a release name. The chart names
    /// each one `{{ include "curie.fullname" . }}-<component>`
    /// (`charts/curie/templates/_helpers.tpl:16-26`), so this is the full set
    /// the sweep has to keep byte-identical for the default release.
    const COMPONENTS: [&str; 7] = [
        "api",
        "ui",
        "langfuse-web",
        "valkey",
        "dispatcher",
        "worker",
        "secrets",
    ];

    fn opts(release: &str, namespace: &str) -> CommonOpts {
        CommonOpts {
            namespace: namespace.into(),
            release: release.into(),
            dry_run: false,
        }
    }

    // --- the negative control -------------------------------------------------

    /// THE regression guard for the whole sweep.
    ///
    /// `"curie".contains("curie")` is true, so the chart's fullname for the
    /// default release is the release name itself and every derived resource
    /// name is exactly what the CLI built before this change. Every install
    /// anyone runs locally, in CI, and on the parity ladder uses `--release
    /// curie`; if this goes red the fix broke all of them.
    ///
    /// The expectation is a literal, never a second call to the rule under
    /// test -- comparing the rule against itself would pass whatever the rule
    /// happened to be.
    #[test]
    fn the_default_release_is_a_byte_identical_no_op() {
        for component in COMPONENTS {
            assert_eq!(
                chart_fullname("curie").resource(component),
                format!("curie-{component}"),
                "the default release must derive the same name it always did"
            );
        }
    }

    // --- the chart's naming rule ----------------------------------------------

    /// `contains`, not `starts_with` and not an exact match: the chart tests
    /// `contains $name .Release.Name`, so a release that merely embeds the
    /// chart name anywhere takes no suffix. A "stricter" reading here would
    /// diverge from what helm actually renders.
    ///
    /// The reported bug: `helm template platform charts/curie` renders
    /// `platform-curie-api`, and the CLI used to ask for `platform-api`.
    #[test]
    fn chart_fullname_suffix_cases() {
        // (name, release, component, expected); `None` checks the bare fullname.
        let cases = [
            ("contains_curie_exact", "curie", None, "curie"),
            ("contains_curie_prefix", "curieish", None, "curieish"),
            (
                "contains_curie_middle",
                "my-curie-prod",
                None,
                "my-curie-prod",
            ),
            (
                "contains_curie_resource",
                "curieish",
                Some("api"),
                "curieish-api",
            ),
            ("no_curie_platform", "platform", None, "platform-curie"),
            ("no_curie_acme_prod", "acme-prod", None, "acme-prod-curie"),
            (
                "no_curie_platform_api",
                "platform",
                Some("api"),
                "platform-curie-api",
            ),
            (
                "no_curie_acme_prod_worker",
                "acme-prod",
                Some("worker"),
                "acme-prod-curie-worker",
            ),
        ];
        for (name, release, component, expected) in cases {
            let fullname = chart_fullname(release);
            match component {
                None => assert_eq!(fullname.as_str(), expected, "{name}"),
                Some(c) => assert_eq!(fullname.resource(c), expected, "{name}"),
            }
        }
    }

    /// Helm applies `trunc 63` to the FULLNAME -- `printf "%s-%s" .Release.Name
    /// $name | trunc 63` -- and the template appends `-<component>` after that,
    /// so a rendered object name can exceed 63 characters. Truncating the
    /// joined string instead yields 63 and names an object the chart never
    /// created. This test is what pins that ordering.
    #[test]
    fn truncation_happens_before_the_component_suffix() {
        let release = "a".repeat(70);
        let fullname = chart_fullname(&release);

        assert_eq!(fullname.as_str(), "a".repeat(63));
        assert_eq!(fullname.as_str().len(), 63);

        let resource = fullname.resource("api");
        assert_eq!(resource, format!("{}-api", "a".repeat(63)));
        assert_eq!(
            resource.len(),
            67,
            "the component suffix is appended after truncation, so 63 + \"-api\""
        );
    }

    /// `trimSuffix "-"` runs after `trunc`, so a cut that lands on a dash
    /// leaves the object named `<...>-api`, never `<...>--api`.
    #[test]
    fn a_trailing_dash_after_truncation_is_trimmed() {
        // 62 `a`s and a dash: the fullname is `<62 a>--curie`, and the 63rd
        // character is the release's own trailing dash.
        let release = format!("{}-", "a".repeat(62));
        let fullname = chart_fullname(&release);

        assert_eq!(fullname.as_str(), "a".repeat(62));
        assert_eq!(fullname.resource("api"), format!("{}-api", "a".repeat(62)));
        assert!(
            !fullname.resource("api").contains("--"),
            "a doubled dash means the trim ran before the truncation"
        );
    }

    /// Sprig's `trimSuffix "-"` removes exactly ONE trailing dash;
    /// `str::trim_end_matches('-')` removes all of them. A release whose
    /// truncation boundary lands after a `--` is where the two diverge, and the
    /// CLI must follow the chart.
    ///
    /// Confirmed against helm rather than against a reading of Sprig. The
    /// release-name path cannot be rendered directly: helm rejects any release
    /// name longer than 53 characters, so no release can reach the 63-character
    /// cut. The `fullnameOverride` branch runs the byte-identical
    /// `| trunc 63 | trimSuffix "-"` pipeline and has no such limit, so
    ///
    ///   helm template platform charts/curie \
    ///     --set fullnameOverride=<61 a's>--<10 z's>
    ///
    /// renders the api Service as `<61 a's>--api` (66 characters): the cut left
    /// `<61 a's>--`, and exactly one dash was removed, leaving one behind for
    /// the component suffix to join to. That is the behavior pinned here.
    #[test]
    fn only_one_trailing_dash_is_trimmed_matching_helms_trimsuffix() {
        // 61 `a`s, then `--`, then filler so the fullname overruns 63. The
        // release does not contain "curie", so the chart appends the suffix and
        // the cut lands exactly on the second of the two dashes.
        let release = format!("{}--{}", "a".repeat(61), "z".repeat(10));
        let fullname = chart_fullname(&release);

        assert_eq!(
            fullname.as_str(),
            format!("{}-", "a".repeat(61)),
            "one dash is trimmed, not both: trimming both would name an object \
             the chart never rendered"
        );
        assert_eq!(fullname.as_str().len(), 62);
        assert!(
            !fullname.as_str().ends_with("--"),
            "the truncation must still have trimmed one dash"
        );

        // helm rendered `<61 a's>--api`: the retained dash plus the template's
        // own `-api`. A `trim_end_matches` implementation gives `<61 a's>-api`.
        assert_eq!(fullname.resource("api"), format!("{}--api", "a".repeat(61)));
        assert_eq!(fullname.resource("api").len(), 66);
    }
    /// Helm's `printf "%s-%s" "" "curie"` is `-curie`. Kubernetes rejects that
    /// name, which is the right place for the failure -- pin what the chart
    /// does rather than "improving" it here and diverging from the render.
    #[test]
    fn an_empty_release_still_produces_the_chart_name() {
        assert_eq!(chart_fullname("").as_str(), "-curie");
        assert_eq!(chart_fullname("").resource("api"), "-curie-api");
    }

    // --- the discovery parse --------------------------------------------------

    /// Discovery reads back the name of a Service selected by label, so the
    /// fullname is whatever precedes the component suffix. Both shapes are
    /// real: `platform-api` is an override install, `platform-curie-api` is
    /// the no-override chart rule.
    #[test]
    fn a_discovered_api_service_name_yields_the_fullname() {
        assert_eq!(
            fullname_from_resource_name("platform-api", "api"),
            Some("platform".to_string())
        );
        assert_eq!(
            fullname_from_resource_name("platform-curie-api", "api"),
            Some("platform-curie".to_string())
        );
    }

    /// A name that does not carry the suffix we asked for is not ours to
    /// truncate. Blind stripping would mint a confidently wrong fullname,
    /// which is worse than falling through to the chart rule.
    #[test]
    fn a_name_without_the_expected_suffix_is_rejected_not_stripped() {
        assert_eq!(fullname_from_resource_name("platform-ui", "api"), None);
        assert_eq!(fullname_from_resource_name("platformapi", "api"), None);
        assert_eq!(fullname_from_resource_name("api", "api"), None);
    }

    /// The jsonpath yields an empty string when the selector matches nothing.
    /// That must be `None` so the caller falls through to the worker probe and
    /// then to `chart_fullname`, rather than resolving to the empty fullname.
    #[test]
    fn empty_discovery_output_yields_none() {
        assert_eq!(fullname_from_resource_name("", "api"), None);
        assert_eq!(fullname_from_resource_name("", "worker"), None);
    }

    /// Step 2 of discovery: with `api.deploy=false` there is no api Service,
    /// but the worker Deployment still carries the release labels. It strips
    /// its OWN suffix, and must not accept a name carrying another one.
    #[test]
    fn the_worker_fallback_strips_its_own_suffix() {
        assert_eq!(
            fullname_from_resource_name("platform-worker", "worker"),
            Some("platform".to_string())
        );
        assert_eq!(
            fullname_from_resource_name("platform-curie-worker", "worker"),
            Some("platform-curie".to_string())
        );
        assert_eq!(fullname_from_resource_name("platform-api", "worker"), None);
    }

    // --- discovery cardinality ------------------------------------------------

    /// The ordinary case: one labelled object, one answer.
    #[test]
    fn exactly_one_match_yields_the_fullname() {
        assert_eq!(
            component_discovery("platform-curie-api\n", "api"),
            ComponentDiscovery::Found(chart_fullname("platform"))
        );
        assert_eq!(
            component_discovery("platform-api", "api"),
            ComponentDiscovery::Found(ReleaseFullname("platform".to_string()))
        );
    }

    /// Zero matches is absence, not failure: the caller falls through to the
    /// worker probe and then to the chart rule, and says nothing, because a
    /// not-yet-installed release is a supported state.
    #[test]
    fn zero_matches_is_not_present() {
        assert_eq!(
            component_discovery("", "api"),
            ComponentDiscovery::NotPresent
        );
        assert_eq!(
            component_discovery("\n  \n", "api"),
            ComponentDiscovery::NotPresent
        );

        let absent = ComponentDiscovery::NotPresent;
        let fallback = chart_fullname("platform");
        assert_eq!(
            absent.fallback_warning("platform-ns", "platform", &fallback),
            None,
            "an absent release must degrade quietly; only a FAILED probe warns"
        );
    }

    /// THE finding. Kubernetes does not enforce label uniqueness, so `items[0]`
    /// could name a workload that is not ours -- a stray `unexpected-api`
    /// carrying the release labels would resolve the fullname to `unexpected`
    /// and point `cluster message`/`comms`/`eval` at it. Two matches are
    /// refused, never resolved to the first.
    #[test]
    fn two_matches_are_refused_not_resolved_to_the_first() {
        let outcome = component_discovery("platform-curie-api\nunexpected-api\n", "api");
        match &outcome {
            ComponentDiscovery::Ambiguous { component, names } => {
                let listed: Vec<&str> = names.iter().map(String::as_str).collect();
                assert_eq!(component.as_str(), "api");
                assert_eq!(listed, ["platform-curie-api", "unexpected-api"]);
            }
            other => panic!("two matches must be refused, not resolved: {other:?}"),
        }
    }

    /// A single match that does not carry the component suffix is rejected, not
    /// blind-stripped -- the rule `fullname_from_resource_name` pins, asserted
    /// here at the level that actually decides what discovery returns.
    #[test]
    fn a_single_match_without_the_suffix_is_rejected_not_stripped() {
        assert_eq!(
            component_discovery("platform-ui\n", "api"),
            ComponentDiscovery::NotPresent
        );
        assert_eq!(
            component_discovery("api\n", "api"),
            ComponentDiscovery::NotPresent,
            "stripping `-api` off `api` leaves an empty fullname"
        );
    }

    /// A FAILED probe is not an absent release. It must warn, say why, and say
    /// that the name in use is a guess -- otherwise `cluster status` reports
    /// the Service as "not found" and masks an RBAC denial.
    #[test]
    fn a_failed_probe_warns_that_the_name_is_a_guess() {
        let denied = ComponentDiscovery::ProbeFailed {
            component: "api".to_string(),
            detail: "Error from server (Forbidden): services is forbidden".to_string(),
        };
        let fallback = chart_fullname("platform");
        let warning = denied
            .fallback_warning("platform-ns", "platform", &fallback)
            .expect("a failed probe must warn");

        assert!(warning.contains("FAILED"), "{warning}");
        assert!(warning.contains("Forbidden"), "{warning}");
        assert!(warning.contains("platform-ns"), "the namespace: {warning}");
        assert!(warning.contains("COMPUTED GUESS"), "{warning}");
        assert!(warning.contains("platform-curie-<component>"), "{warning}");
        assert!(
            warning.contains("nameOverride/fullnameOverride"),
            "{warning}"
        );
    }

    /// The ambiguity warning has to be actionable: the namespace, the selector,
    /// and every candidate name, so the operator can see the collision it has
    /// to resolve.
    #[test]
    fn the_ambiguity_warning_names_the_selector_and_the_candidates() {
        let ambiguous = ComponentDiscovery::Ambiguous {
            component: "api".to_string(),
            names: vec![
                "platform-curie-api".to_string(),
                "unexpected-api".to_string(),
            ],
        };
        let fallback = chart_fullname("platform");
        let warning = ambiguous
            .fallback_warning("platform-ns", "platform", &fallback)
            .expect("an ambiguous match must warn");

        assert!(warning.contains("platform-ns"), "{warning}");
        assert!(
            warning.contains(&component_selector("platform", "api")),
            "{warning}"
        );
        assert!(warning.contains("platform-curie-api"), "{warning}");
        assert!(warning.contains("unexpected-api"), "{warning}");
        assert!(warning.contains("COMPUTED GUESS"), "{warning}");
    }

    /// A resolved name wins from either probe; otherwise a PROBLEM outranks
    /// absence, so a denied api probe is not buried by an absent worker.
    #[test]
    fn a_probe_problem_outranks_an_absent_second_probe() {
        let denied = ComponentDiscovery::ProbeFailed {
            component: "api".to_string(),
            detail: "forbidden".to_string(),
        };
        let absent = ComponentDiscovery::NotPresent;
        let found = ComponentDiscovery::Found(chart_fullname("platform"));

        assert_eq!(
            preferred_probe_outcome(denied.clone(), absent.clone()),
            denied
        );
        assert_eq!(
            preferred_probe_outcome(absent.clone(), denied.clone()),
            denied
        );
        // A real answer from either probe still wins.
        assert_eq!(preferred_probe_outcome(denied, found.clone()), found);
        assert_eq!(
            preferred_probe_outcome(absent.clone(), absent.clone()),
            absent
        );
    }

    // --- the chart Secret's offline name --------------------------------------

    /// `release_secret_name_or_default` fell back to `format!("{release}-secrets")`,
    /// the raw chart-resource form #1533 names explicitly. A `platform` install
    /// renders `platform-curie-secrets`, so the old fallback had `migrate-store`
    /// stage a pod against a Secret that does not exist. The fallback is now the
    /// `secrets` resource of `chart_fullname`, pinned here as a literal rather
    /// than by re-deriving it.
    #[test]
    fn the_secret_fallback_uses_the_chart_rule_for_a_non_default_release() {
        assert_eq!(
            chart_fullname("platform").resource("secrets"),
            "platform-curie-secrets"
        );
        assert_eq!(
            chart_fullname("acme-prod").resource("secrets"),
            "acme-prod-curie-secrets"
        );
    }

    /// The negative control for that change: `"curie".contains("curie")`, so
    /// the default release's Secret name is byte-identical to the computed
    /// `format!("{release}-secrets")` it replaced. Every local, CI, and
    /// parity-ladder install uses `--release curie`.
    #[test]
    fn the_secret_fallback_is_byte_identical_for_the_default_release() {
        assert_eq!(chart_fullname("curie").resource("secrets"), "curie-secrets");
        assert_eq!(
            chart_fullname("my-curie-prod").resource("secrets"),
            "my-curie-prod-secrets"
        );
    }

    // --- rendered argv for a non-default release ------------------------------

    /// `cluster status` under a release that does not contain the chart name.
    /// The literals are what `helm template platform charts/curie` actually
    /// renders; before this change the CLI asked for `platform-ui` and
    /// `platform-langfuse-web`, which do not exist.
    #[test]
    fn status_queries_the_chart_rendered_services_for_a_non_default_release() {
        let o = opts("platform", "platform-ns");
        let lines: Vec<String> = status_commands(&o, &chart_fullname("platform"))
            .iter()
            .map(OpsCommand::display)
            .collect();

        assert!(
            lines.contains(&"kubectl get svc platform-curie-ui -n platform-ns -o json".to_string()),
            "status must query the chart-rendered ui Service: {lines:#?}"
        );
        assert!(
            lines.contains(
                &"kubectl get svc platform-curie-langfuse-web -n platform-ns -o json".to_string()
            ),
            "status must query the chart-rendered langfuse Service: {lines:#?}"
        );
        assert!(
            !lines.iter().any(|line| line.contains("svc platform-ui ")
                || line.contains("svc platform-langfuse-web ")),
            "the raw release name must not reach a service query: {lines:#?}"
        );
    }

    /// `cluster observability` resolves the same two Services and had the same
    /// defect.
    #[test]
    fn observability_queries_the_chart_rendered_services_for_a_non_default_release() {
        let o = opts("platform", "platform-ns");
        let lines: Vec<String> = observability_commands(&o, &chart_fullname("platform"))
            .iter()
            .map(OpsCommand::display)
            .collect();

        assert!(
            lines.contains(&"kubectl get svc platform-curie-ui -n platform-ns -o json".to_string()),
            "observability must query the chart-rendered ui Service: {lines:#?}"
        );
        assert!(
            lines.contains(
                &"kubectl get svc platform-curie-langfuse-web -n platform-ns -o json".to_string()
            ),
            "observability must query the chart-rendered langfuse Service: {lines:#?}"
        );
        assert!(
            !lines.iter().any(|line| line.contains("svc platform-ui ")
                || line.contains("svc platform-langfuse-web ")),
            "the raw release name must not reach a service query: {lines:#?}"
        );
    }

    /// The default release renders the same argv it always has. The sibling
    /// `status_lists_the_readonly_commands` pins this at the argv level too;
    /// this is the observability half of that control.
    #[test]
    fn the_default_release_renders_the_same_service_argv_it_always_did() {
        let o = opts("curie", "curie");
        let lines: Vec<String> = observability_commands(&o, &chart_fullname("curie"))
            .iter()
            .map(OpsCommand::display)
            .collect();

        assert!(
            lines.contains(&"kubectl get svc curie-ui -n curie -o json".to_string()),
            "{lines:#?}"
        );
        assert!(
            lines.contains(&"kubectl get svc curie-langfuse-web -n curie -o json".to_string()),
            "{lines:#?}"
        );
    }
}

/// The fullname implied by a discovered object name, or `None` when that name
/// does not carry the component suffix we selected on.
///
/// Pure, extracted for the same reason [`pick_release_secret`] is: the part
/// that can be wrong is the selection rule, and it has to be testable with no
/// cluster. Rejecting rather than blind-stripping is load-bearing -- a name
/// that does not end in `-<component>` is not ours to truncate, and a
/// confidently wrong fullname is worse than falling through to the chart rule.
pub fn fullname_from_resource_name(name: &str, component: &str) -> Option<String> {
    let fullname = name.trim().strip_suffix(&format!("-{component}"))?;
    if fullname.is_empty() {
        return None;
    }
    Some(fullname.to_string())
}

/// The outcome of one discovery probe, kept as four distinct cases on purpose.
///
/// The probe used to collapse "this release is not installed", "kubectl is not
/// on PATH", "RBAC denied the read" and "two objects matched" into a single
/// `None`, and the caller then silently computed a name. The distinction that
/// matters: falling back for a genuinely ABSENT or not-yet-installed release is
/// defensible -- `doctor` and a fresh namespace must still work -- while
/// falling back because the probe FAILED is a guess dressed as an answer, and
/// doing it silently is the defect. Each case is its own variant so
/// [`release_fullname`] can say which one happened.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ComponentDiscovery {
    /// Exactly one labelled object matched and its name carries the component
    /// suffix: the release's rendered fullname, read off the cluster.
    Found(ReleaseFullname),
    /// The probe ran and answered: this release has no such object.
    NotPresent,
    /// The probe did not answer -- kubectl missing, unreachable API server,
    /// RBAC denial, malformed request. Carries the first line of stderr.
    ProbeFailed { component: String, detail: String },
    /// More than one object carried the release's labels for this component.
    /// Kubernetes does not enforce label uniqueness, so this is reachable with
    /// a hand-applied or copy-pasted object, and taking `items[0]` would
    /// silently point every downstream verb at a workload that is not ours.
    Ambiguous {
        component: String,
        names: Vec<String>,
    },
}

impl ComponentDiscovery {
    /// The warning an operator must see before this outcome degrades into a
    /// COMPUTED name, or `None` when degrading is the honest, normal thing.
    ///
    /// Pure, so the wording -- the part that has to be actionable -- is
    /// testable with no cluster.
    pub fn fallback_warning(
        &self,
        namespace: &str,
        release: &str,
        fallback: &ReleaseFullname,
    ) -> Option<String> {
        let guess = format!(
            "the name being used, `{}`, is a COMPUTED GUESS from the chart's default \
             naming and is WRONG on an install using nameOverride/fullnameOverride",
            fallback.resource("<component>")
        );
        match self {
            // A real answer needs no caveat, and an absent release is the
            // documented reason this path has a fallback at all.
            Self::Found(_) | Self::NotPresent => None,
            Self::ProbeFailed { component, detail } => Some(format!(
                "could not discover release `{release}` resource names in namespace \
                 `{namespace}`: the kubectl probe for the `{component}` object FAILED \
                 ({detail}). Continuing, but {guess}. Check kubectl access and RBAC \
                 (get/list on services and deployments in `{namespace}`)."
            )),
            Self::Ambiguous { component, names } => Some(format!(
                "refusing to choose: {} objects in namespace `{namespace}` match \
                 `{}` ({}). Curie cannot tell which one belongs to release `{release}`, \
                 so it targets NONE of them. Continuing, but {guess}. Relabel or remove \
                 the objects that are not part of release `{release}`.",
                names.len(),
                component_selector(release, component),
                names.join(", ")
            )),
        }
    }
}

/// The outcome implied by the names a probe matched.
///
/// Pure, extracted for the same reason [`fullname_from_resource_name`] is: the
/// cardinality rule is the part that can be wrong, and it has to be testable
/// with no cluster.
///
/// EXACTLY ONE match resolves. Zero is absence. Two or more is
/// [`ComponentDiscovery::Ambiguous`] and never `names[0]`: those labels are not
/// unique by construction, so a stray Service named `unexpected-api` carrying
/// the release's labels would otherwise resolve the fullname to `unexpected`
/// and send `cluster message`/`comms`/`eval` at an unrelated workload.
///
/// Two legitimate releases are NOT this case: the selector pins
/// `app.kubernetes.io/instance=<release>`, so another release's objects never
/// match in the first place.
pub fn component_discovery(names: &str, component: &str) -> ComponentDiscovery {
    let matched: Vec<String> = names
        .lines()
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(str::to_string)
        .collect();

    match matched.len() {
        0 => ComponentDiscovery::NotPresent,
        1 => match fullname_from_resource_name(&matched[0], component) {
            Some(fullname) => ComponentDiscovery::Found(ReleaseFullname(fullname)),
            // Labelled for the component but not NAMED for it: not ours to
            // truncate. Fall through to the next probe rather than mint a
            // confidently wrong fullname.
            None => ComponentDiscovery::NotPresent,
        },
        _ => ComponentDiscovery::Ambiguous {
            component: component.to_string(),
            names: matched,
        },
    }
}

/// One discovery probe: select the release's `<component>` objects by label and
/// read their names back.
///
/// The jsonpath ranges over ALL matches rather than reading `.items[0]`, so
/// cardinality is observable at all -- a single-item jsonpath cannot tell one
/// match from three.
async fn discover_component_fullname(
    namespace: &str,
    release: &str,
    kind: &str,
    component: &str,
) -> ComponentDiscovery {
    let cmd = OpsCommand::new(
        "kubectl",
        vec![
            plain("-n"),
            plain(namespace),
            plain("get"),
            plain(kind),
            plain("-l"),
            plain(component_selector(release, component)),
            plain("-o"),
            plain("jsonpath={range .items[*]}{.metadata.name}{\"\\n\"}{end}"),
        ],
    );
    match run_capture(&cmd).await {
        Ok((true, out, _err)) => component_discovery(&out, component),
        Ok((false, _out, err)) => {
            let detail = err.trim().lines().next().unwrap_or("no stderr");
            ComponentDiscovery::ProbeFailed {
                component: component.to_string(),
                detail: detail.to_string(),
            }
        }
        Err(exc) => ComponentDiscovery::ProbeFailed {
            component: component.to_string(),
            detail: exc.to_string(),
        },
    }
}

/// Which of the two probes' outcomes to report.
///
/// A resolved name wins from either probe. Otherwise a PROBLEM (a failed probe,
/// an ambiguous match) outranks absence, because absence is the one case that
/// degrades silently and it must not mask the other two.
fn preferred_probe_outcome(
    api: ComponentDiscovery,
    worker: ComponentDiscovery,
) -> ComponentDiscovery {
    if matches!(api, ComponentDiscovery::Found(_)) {
        return api;
    }
    if matches!(worker, ComponentDiscovery::Found(_)) {
        return worker;
    }
    if matches!(api, ComponentDiscovery::NotPresent) {
        return worker;
    }
    api
}

/// The release's rendered fullname, read off the cluster.
///
/// Discovered rather than computed for the same reason [`release_secret_name`]
/// is: `nameOverride` and `fullnameOverride` both change the rendered name and
/// neither is visible from the release name alone. It works because
/// `curie.selectorLabels` (`charts/curie/templates/_helpers.tpl:40-44`) emits
/// `app.kubernetes.io/instance: {{ .Release.Name }}` and
/// `app.kubernetes.io/component: {{ .component }}` and reads NEITHER override,
/// so the labels stay stable on exactly the installs whose NAMES do not.
/// Verified against both override renders, and pinned by
/// `overrides_preserve_the_discovery_labels`.
///
/// Two probes, deliberately: the api Service first, then the worker Deployment.
/// `api.deploy=false` is a supported install with no api Service, and the
/// worker Deployment still carries the release labels.
///
/// Neither probe picks among matches. `app.kubernetes.io/instance=<release>`
/// separates two legitimate releases, but nothing in Kubernetes stops a stray
/// object from carrying the same pair of labels, so a set of size two or more
/// is refused rather than resolved -- see [`component_discovery`].
async fn discover_release_fullname(namespace: &str, release: &str) -> ComponentDiscovery {
    let api = discover_component_fullname(namespace, release, "svc", "api").await;
    if matches!(api, ComponentDiscovery::Found(_)) {
        return api;
    }
    let worker = discover_component_fullname(namespace, release, "deployment", "worker").await;
    preferred_probe_outcome(api, worker)
}

/// The per-process memo behind [`release_fullname_discovery`]. One
/// [`tokio::sync::OnceCell`] per `(namespace, release)`, handed out under a std
/// mutex that is never held across an await. It stores the raw discovery
/// outcome so callers can choose whether falling back to the chart name is
/// safe for their operation.
type ReleaseFullnameDiscoveryCache = std::sync::Mutex<
    std::collections::HashMap<
        (String, String),
        std::sync::Arc<tokio::sync::OnceCell<ComponentDiscovery>>,
    >,
>;

static RELEASE_FULLNAME_DISCOVERY_CACHE: std::sync::LazyLock<ReleaseFullnameDiscoveryCache> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashMap::new()));

/// The fallback adapter memo behind [`release_fullname`]. It preserves the
/// existing once per process fallback warning behavior while taking every raw
/// outcome from [`release_fullname_discovery`].
type ReleaseFullnameFallbackCache = std::sync::Mutex<
    std::collections::HashMap<
        (String, String),
        std::sync::Arc<tokio::sync::OnceCell<ReleaseFullname>>,
    >,
>;

static RELEASE_FULLNAME_FALLBACK_CACHE: std::sync::LazyLock<ReleaseFullnameFallbackCache> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashMap::new()));

/// Return the cached raw release fullname discovery outcome.
///
/// This is the only path that probes component names. Callers that can safely
/// use the chart-computed fallback should use [`release_fullname`] instead.
pub(crate) async fn release_fullname_discovery(
    namespace: &str,
    release: &str,
) -> ComponentDiscovery {
    // The std mutex is held only long enough to hand back this key's cell --
    // never across the await below, which is what would deadlock the runtime.
    let cell = {
        let mut cache = RELEASE_FULLNAME_DISCOVERY_CACHE
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        cache
            .entry((namespace.to_string(), release.to_string()))
            .or_default()
            .clone()
    };
    cell.get_or_init(|| discover_release_fullname(namespace, release))
        .await
        .clone()
}

/// The release's fullname: discovered from the cluster, falling back to the
/// chart's no-override rule.
///
/// The fallback enabled live entry point. Callers that can safely use the
/// chart computed name resolve here, while mutating callers that need a
/// confirmed resource target use [`release_fullname_discovery`] directly.
/// Discovery finding nothing is normal rather than an error -- `doctor` and a
/// not-yet-installed release must still work -- so this never fails.
///
/// It is not, however, silent about WHY it degraded. A failed probe (RBAC
/// denial, no kubectl, unreachable API server) and an ambiguous match both warn
/// before the computed name is used, because on an install using
/// `nameOverride`/`fullnameOverride` that name is known to be wrong: without
/// the warning `cluster status` reports "not found" for a Service that exists
/// and a self-plumbed deploy fails against a name helm never rendered. Control
/// flow is deliberately unchanged -- the fallback still happens, loudly.
/// A mutating caller that needs a confirmed resource target must inspect
/// [`release_fullname_discovery`] directly and fail closed on every outcome
/// other than [`ComponentDiscovery::Found`].
///
/// Resolve LAZILY, on the branch that actually needs a cluster-derived name.
/// Resolving at a verb's entry point fires kubectl on the explicit-`--api-url`
/// and `--dry-run` paths, which are contractually cluster-offline
/// (`cli/tests/cluster_connection_transport.rs`). Under `--dry-run`, call
/// [`chart_fullname`] directly and make no cluster call at all.
///
/// MEMOIZED for the lifetime of the process, keyed by `(namespace, release)`.
/// A single verb resolves the same release's fullname from several places --
/// `doctor` asks once through `discover_api_url` and again through
/// `api_nodeport`, and `cluster status` needs it for two Service reads -- and
/// each of those was a separate kubectl round trip for an answer the process
/// already had. The [`tokio::sync::OnceCell`] also dedups CONCURRENT callers,
/// so two probes joined into one stage issue one discovery between them rather
/// than racing to make the same call twice.
///
/// Two consequences, both deliberate:
///
/// - Every raw discovery outcome is cached, so callers share one probe result
///   without making a fallback choice on another caller's behalf. This adapter
///   separately caches its mapped fullname, preserving one fallback warning per
///   namespace and release.
/// - No verb resolves a fullname both BEFORE and AFTER mutating the cluster
///   within one process: `cluster up` and `cluster down` never call this (they
///   name chart resources through the chart's own templates), so there is no
///   window in which a cached miss could outlive the install that would have
///   turned it into a hit.
pub async fn release_fullname(namespace: &str, release: &str) -> ReleaseFullname {
    // The std mutex is held only long enough to hand back this key's cell --
    // never across the await below, which is what would deadlock the runtime.
    let cell = {
        let mut cache = RELEASE_FULLNAME_FALLBACK_CACHE
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        cache
            .entry((namespace.to_string(), release.to_string()))
            .or_default()
            .clone()
    };
    cell.get_or_init(|| async {
        match release_fullname_discovery(namespace, release).await {
            ComponentDiscovery::Found(fullname) => fullname,
            outcome => {
                let fallback = chart_fullname(release);
                if let Some(warning) = outcome.fallback_warning(namespace, release, &fallback) {
                    crate::ui::ui().warn(&warning);
                }
                fallback
            }
        }
    })
    .await
    .clone()
}

/// The release's sealing keys (ADR-0094): current first, then the previous one
/// if a rotation is in progress. Follows the operator's own
/// `sealing.{privateKey,previousPrivateKey}ExistingSecret` when configured
/// (#1759), otherwise the chart's own Secret.
///
/// Returns whatever is present. An empty vector means this release has no
/// sealing key, which the caller must report rather than work around -- sealing
/// against nothing, or "decrypting" without a key, both produce a connector
/// that starts and then fails every call.
pub async fn read_sealing_keys(namespace: &str, release: &str) -> Vec<String> {
    let mut keys = Vec::new();
    for (default_data_key, existing_secret_key, existing_secret_key_key) in [
        (
            "sealingPrivateKey",
            "sealing.privateKeyExistingSecret",
            "sealing.privateKeyExistingSecretKey",
        ),
        (
            "sealingPreviousPrivateKey",
            "sealing.previousPrivateKeyExistingSecret",
            "sealing.previousPrivateKeyExistingSecretKey",
        ),
    ] {
        if let Some(value) = read_direct_passthrough_secret(
            namespace,
            release,
            default_data_key,
            existing_secret_key,
            existing_secret_key_key,
        )
        .await
        {
            if !value.trim().is_empty() {
                keys.push(value);
            }
        }
    }
    keys
}

/// Read one data key out of a release's chart Secret, decoded server-side by
/// kubectl's `base64decode` so the plaintext never lands in argv (#524). `None`
/// when the Secret, the key, or the cluster is unreachable; the caller turns
/// that into an actionable error naming its own escape-hatch flag.
async fn read_release_secret(namespace: &str, release: &str, data_key: &str) -> Option<String> {
    let secret = release_secret_name(namespace, release).await?;
    read_secret_key(namespace, &secret, data_key).await
}

/// Read one data key out of a NAMED Secret -- not necessarily the release's own
/// chart Secret, since a direct-passthrough credential's `existingSecret` names
/// an operator-managed Secret elsewhere in the namespace. Decoded server-side by
/// kubectl's `base64decode` so the plaintext never lands in argv (#524). `None`
/// when the Secret, the key, or the cluster is unreachable.
pub(crate) async fn read_secret_key(
    namespace: &str,
    secret_name: &str,
    data_key: &str,
) -> Option<String> {
    let cmd = OpsCommand::new(
        "kubectl",
        vec![
            plain("-n"),
            plain(namespace),
            plain("get"),
            plain("secret"),
            plain(secret_name),
            plain("-o"),
            plain(format!(
                "go-template={{{{ index .data \"{data_key}\" | base64decode }}}}"
            )),
        ],
    );
    match run_capture(&cmd).await {
        Ok((true, out, _)) if !out.trim().is_empty() => Some(out.trim().to_string()),
        _ => None,
    }
}

/// Read a direct-passthrough credential (issue #1759), following the operator's
/// own `existingSecret` when one is configured for this key and otherwise
/// falling back to the chart's own Secret and its published key name -- the
/// same BYO-wins precedence the chart templates themselves use.
///
/// Without this, a CLI verb that reads the credential straight from the
/// chart's own Secret (as every one of these did before the BYO escape
/// existed) silently reads nothing for anyone who adopts it, even though the
/// deployed workload resolves correctly from the operator's Secret.
async fn read_direct_passthrough_secret(
    namespace: &str,
    release: &str,
    default_data_key: &str,
    existing_secret_key: &str,
    existing_secret_key_key: &str,
) -> Option<String> {
    let common = CommonOpts {
        namespace: namespace.to_string(),
        release: release.to_string(),
        dry_run: false,
    };
    let existing = fetch_existing_values(&common).await.ok().flatten();
    match resolve_existing_secret_ref(
        existing.as_ref(),
        existing_secret_key,
        existing_secret_key_key,
        default_data_key,
    ) {
        Some((secret_name, data_key)) => read_secret_key(namespace, &secret_name, &data_key).await,
        None => read_release_secret(namespace, release, default_data_key).await,
    }
}

/// Where the platform API can be reached from outside the cluster (#1130).
///
/// One structural answer for both `discover_api_url` and the `cluster
/// observability` API row, so the two cannot take different fallback paths.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ApiEndpoint {
    /// The UI's `/api` proxy on the UI Service's NodePort. `cluster deploy`
    /// historically reached the API this way on a default install.
    UiProxy(String),
    /// The api Service's own NodePort. No `/api` suffix: this is the API
    /// itself, not the UI proxy.
    ApiNodePort(String),
    /// A Service was read but neither yields a URL; only a port-forward to the
    /// api Service reaches it.
    PortForward(ApiUnreachable),
    /// Neither Service could be read.
    Unreadable,
}

/// Why no NodePort route exists, phrased around the UI Service because that is
/// the route a default install takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ApiUnreachable {
    /// A NodePort route exists but no node host could be determined.
    NoHost,
    UiNodePortUnassigned,
    /// ClusterIP or another non-NodePort type (`--no-expose`).
    UiNotExposed,
    UiUnreadable,
    /// No UI Service (`ui.deploy=false`).
    UiAbsent,
}

/// Resolve the platform API endpoint from the UI and api Service JSON (`None`
/// when kubectl could not read that Service) and the node host. Precedence: UI
/// NodePort, then api NodePort, then a port-forward hint.
fn resolve_api_endpoint(ui: Option<&str>, api: Option<&str>, host: Option<&str>) -> ApiEndpoint {
    let ui_service = ui.map(parse_service);
    let api_service = api.map(parse_service);
    let node_port = |service: &Option<Option<(String, Option<u16>, u16)>>| match service {
        Some(Some((svc_type, Some(np), _))) if svc_type == "NodePort" => Some(*np),
        _ => None,
    };
    let (ui_node_port, api_node_port) = (node_port(&ui_service), node_port(&api_service));
    if let Some(host) = host {
        if let Some(np) = ui_node_port {
            return ApiEndpoint::UiProxy(node_http_url(host, np, "/api"));
        }
        if let Some(np) = api_node_port {
            return ApiEndpoint::ApiNodePort(node_http_url(host, np, ""));
        }
    }
    if ui.is_none() && api.is_none() {
        return ApiEndpoint::Unreadable;
    }
    if ui_node_port.is_some() || api_node_port.is_some() {
        return ApiEndpoint::PortForward(ApiUnreachable::NoHost);
    }
    ApiEndpoint::PortForward(match ui_service {
        None => ApiUnreachable::UiAbsent,
        Some(None) => ApiUnreachable::UiUnreadable,
        Some(Some((svc_type, _, _))) if svc_type == "NodePort" => {
            ApiUnreachable::UiNodePortUnassigned
        }
        Some(Some(_)) => ApiUnreachable::UiNotExposed,
    })
}

/// `discover_api_url`'s reading of an [`ApiEndpoint`]: a URL, or a usage error
/// in `cluster deploy`'s vocabulary, where `--api-url` is a real escape hatch.
fn discovered_api_url(
    endpoint: ApiEndpoint,
    o: &CommonOpts,
    fullname: &ReleaseFullname,
) -> Result<String> {
    let ui_svc = fullname.resource("ui");
    let api_svc = fullname.resource("api");
    // The port-forward hint names 8000:8000, not the old 8123: `cluster
    // deploy` no longer binds 8123 for its own tunnel, and a hint naming that
    // exact port would send the operator at the thing #1533 fixed.
    let api_route = format!(
        "{api_svc} is not NodePort-exposed either; expose it with --set api.service.type=NodePort, or pass --api-url (e.g. via `kubectl port-forward svc/{api_svc} {API_SERVICE_PORT}:{API_SERVICE_PORT}`)"
    );
    let reason = match endpoint {
        ApiEndpoint::UiProxy(url) | ApiEndpoint::ApiNodePort(url) => return Ok(url),
        ApiEndpoint::Unreadable => format!(
            "could not read the {ui_svc} or {api_svc} service in namespace {} to discover the platform API URL; pass --api-url to target the API directly",
            o.namespace
        ),
        ApiEndpoint::PortForward(ApiUnreachable::NoHost) => {
            "could not determine a node host to reach the UI /api proxy or the api NodePort; pass --api-url to target the API directly".to_string()
        }
        ApiEndpoint::PortForward(ApiUnreachable::UiNodePortUnassigned) => format!(
            "the UI service is NodePort but has not been assigned a nodePort yet, so wait for the release to settle; {api_route}"
        ),
        ApiEndpoint::PortForward(ApiUnreachable::UiNotExposed) => format!(
            "the UI service is not NodePort-exposed (installed with --no-expose?), so re-run `cluster up` without --no-expose; {api_route}"
        ),
        ApiEndpoint::PortForward(ApiUnreachable::UiUnreadable) => {
            "could not read the UI service to discover the platform API URL; pass --api-url to target the API directly".to_string()
        }
        ApiEndpoint::PortForward(ApiUnreachable::UiAbsent) => format!(
            "the {ui_svc} service is absent (ui.deploy=false?) and {api_route}"
        ),
    };
    Err(api_url_usage_err(reason))
}

/// Discover the platform API URL for a release.
///
/// Reads the UI and api Services together and resolves them with
/// [`resolve_api_endpoint`]. `ui.deploy=false` is a legitimate way to run a
/// Slack-only bot with a smaller footprint, and a UI that is present but not
/// NodePort-exposed must not hide an api NodePort (#1068, #1130).
pub async fn discover_api_url(namespace: &str, release: &str) -> Result<String> {
    let common = CommonOpts {
        namespace: namespace.to_string(),
        release: release.to_string(),
        dry_run: false,
    };
    // This function is only reached when no `--api-url` was supplied, so it is
    // already a cluster path: resolving the fullname here keeps the explicit
    // `--api-url` and `--dry-run` routes free of any kubectl call.
    //
    // The host lookup needs no fullname, so it runs alongside the resolution
    // rather than behind it -- the same idiom as
    // `cluster_observability_endpoints`. Only the Service reads below have to
    // wait for the name.
    let (fullname, host) = tokio::join!(release_fullname(namespace, release), resolve_node_host());
    let (ui_svc, api_svc) = tokio::join!(
        fetch_service(&common, &fullname, "ui"),
        fetch_service(&common, &fullname, "api"),
    );
    discovered_api_url(
        resolve_api_endpoint(ui_svc.as_deref(), api_svc.as_deref(), host.as_deref()),
        &common,
        &fullname,
    )
}

/// First node InternalIP from `kubectl get nodes -o json`.
fn node_internal_ip(nodes_json: &str) -> Option<String> {
    let v: serde_json::Value = serde_json::from_str(nodes_json).ok()?;
    for node in v.get("items")?.as_array()? {
        let addrs = node.get("status")?.get("addresses")?.as_array()?;
        for a in addrs {
            if a.get("type").and_then(|t| t.as_str()) == Some("InternalIP") {
                if let Some(ip) = a.get("address").and_then(|s| s.as_str()) {
                    return Some(ip.to_string());
                }
            }
        }
    }
    None
}

/// Print one service's access URL: a NodePort URL when exposed, else the
/// port-forward command to reach a ClusterIP service.
/// One resolved service URL row for `cluster status`. Owns its data so the
/// status reading can be rendered (byte-identical to the prior `ui.kv` output)
/// or serialized under `--json` (#485), instead of printing inline.
#[derive(Debug)]
pub struct ServiceUrl {
    label: String,
    name: String,
    namespace: String,
    api: bool,
    kind: ServiceUrlKind,
}

#[derive(Debug)]
enum ServiceUrlKind {
    NotFound,
    NodePortUrl(String),
    UnassignedNodePort,
    PortForward { local: u16, port: u16 },
    Unreadable,
}

impl ServiceUrl {
    /// Build the shared port-forward text after the caller chooses whether the
    /// URL target is plain (JSON) or styled (human output).
    fn port_forward_hint(&self, local: u16, port: u16, target: &str) -> String {
        port_forward_hint_with(&self.namespace, &self.name, local, port, target)
    }

    fn to_json(&self) -> serde_json::Value {
        let (url, note): (Option<String>, Option<String>) = match &self.kind {
            ServiceUrlKind::NodePortUrl(url) => (Some(url.clone()), None),
            ServiceUrlKind::NotFound => (None, Some(format!("service {} not found", self.name))),
            ServiceUrlKind::UnassignedNodePort => (
                None,
                Some(format!(
                    "service {} is NodePort but exposes no nodePort yet",
                    self.name
                )),
            ),
            ServiceUrlKind::PortForward { local, port } => {
                let suffix_path = api_suffix_path(self.api);
                (
                    None,
                    Some(self.port_forward_hint(
                        *local,
                        *port,
                        &format!("http://localhost:{local}{suffix_path}"),
                    )),
                )
            }
            ServiceUrlKind::Unreadable => {
                (None, Some(format!("could not read service {}", self.name)))
            }
        };
        serde_json::json!({"name": self.label, "url": url, "note": note})
    }

    fn render(&self, ui: &crate::ui::Ui) {
        match &self.kind {
            ServiceUrlKind::NodePortUrl(url) => ui.kv(&self.label, &ui.url(url)),
            ServiceUrlKind::NotFound => {
                ui.kv(&self.label, &format!("service {} not found", self.name))
            }
            ServiceUrlKind::UnassignedNodePort => ui.kv(
                &self.label,
                &format!(
                    "service {} is NodePort but exposes no nodePort yet",
                    self.name
                ),
            ),
            ServiceUrlKind::PortForward { local, port } => {
                let suffix_path = api_suffix_path(self.api);
                ui.kv(
                    &self.label,
                    &self.port_forward_hint(
                        *local,
                        *port,
                        &ui.url(&format!("http://localhost:{local}{suffix_path}")),
                    ),
                )
            }
            ServiceUrlKind::Unreadable => ui.kv(
                &self.label,
                &format!("could not read service {}", self.name),
            ),
        }
    }
}

/// One `cluster status` URL row.
///
/// The displayed `name` and the name `svc_cmd` QUERIES come from the same
/// resolved fullname on purpose: they diverged before, so status could report a
/// service it had never asked about.
async fn resolve_service_url(
    o: &CommonOpts,
    fullname: &ReleaseFullname,
    suffix: &str,
    label: &str,
    host: &str,
    api: bool,
) -> ServiceUrl {
    let name = fullname.resource(suffix);
    let mk = |kind| ServiceUrl {
        label: label.to_string(),
        name: name.clone(),
        namespace: o.namespace.clone(),
        api,
        kind,
    };
    let (ok, out, _) = match run_capture(&svc_cmd(o, fullname, suffix)).await {
        Ok(res) => res,
        Err(_) => return mk(ServiceUrlKind::NotFound),
    };
    if !ok {
        return mk(ServiceUrlKind::NotFound);
    }
    // Same discovery core as `cluster observability` (#460); this owns the
    // wording, so the status output stays byte-identical.
    let kind = match resolve_service_endpoint(&out, host, api) {
        ServiceEndpoint::NodePortUrl(url) => ServiceUrlKind::NodePortUrl(url),
        ServiceEndpoint::UnassignedNodePort => ServiceUrlKind::UnassignedNodePort,
        ServiceEndpoint::PortForwardHint { local, port } => {
            ServiceUrlKind::PortForward { local, port }
        }
        ServiceEndpoint::Unreadable => ServiceUrlKind::Unreadable,
    };
    mk(kind)
}

/// From `kubectl get svc -o json`, return (type, first nodePort, first port).
pub(super) fn parse_service(svc_json: &str) -> Option<(String, Option<u16>, u16)> {
    let v: serde_json::Value = serde_json::from_str(svc_json).ok()?;
    let spec = v.get("spec")?;
    let svc_type = spec.get("type").and_then(|t| t.as_str())?.to_string();
    let first_port = spec.get("ports")?.as_array()?.first()?;
    let node_port = first_port
        .get("nodePort")
        .and_then(|p| p.as_u64())
        .map(|p| p as u16);
    let port = first_port.get("port").and_then(|p| p.as_u64()).unwrap_or(0) as u16;
    Some((svc_type, node_port, port))
}

// ---------------------------------------------------------------------------
// Observability twin (issue #460).
// ---------------------------------------------------------------------------

/// Structured result of resolving one service's access endpoint.
///
/// A pure, structured value rather than a pre-formatted string: the caller owns
/// all formatting, because `cluster status`'s notes embed the service **name**
/// and its ClusterIP hint embeds **namespace + name** plus a styled `ui.url(..)`
/// mid-string. Pre-formatting that into a plain URL would break the PR#34
/// "status output visually unchanged" prior intent.
///
/// The four variants map the exact `parse_service` match arms in
/// `print_service_url`; the svc-fetch-failure / `!ok` "service not found" arms
/// stay in the async wrapper, before any JSON exists.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServiceEndpoint {
    /// NodePort-exposed: a fully built URL via `node_http_url(host, np, path)`.
    NodePortUrl(String),
    /// Type NodePort but no nodePort assigned yet.
    UnassignedNodePort,
    /// ClusterIP/other: reachable only via a port-forward.
    /// `local` is non-privileged: service ports below 1024 are offset by
    /// 18000, while an absent service port falls back to 8080.
    PortForwardHint { local: u16, port: u16 },
    /// `parse_service` returned None (malformed/unreadable JSON).
    Unreadable,
}

/// The non-privileged local port a service port is forwarded to: ports below
/// 1024 are offset by 18000, and an absent service port falls back to 8080.
/// `cluster status` hints and `cluster access` forward to the same port.
pub(super) fn forward_local_port(port: u16) -> u16 {
    match port {
        0 => 8080,
        1..=1023 => port + 18000,
        _ => port,
    }
}

/// The path suffix that selects the console's API-backed view.
pub(super) fn api_suffix_path(api: bool) -> &'static str {
    if api {
        "/?api=1"
    } else {
        ""
    }
}

/// Pure discovery core shared by `cluster status` and `cluster observability`:
/// map a service's JSON + a resolved node host to a structured endpoint.
/// `api` appends the Console's `/?api=1` suffix path.
fn resolve_service_endpoint(svc_json: &str, host: &str, api: bool) -> ServiceEndpoint {
    let path = api_suffix_path(api);
    match parse_service(svc_json) {
        Some((svc_type, node_port, _)) if svc_type == "NodePort" => match node_port {
            Some(np) => ServiceEndpoint::NodePortUrl(node_http_url(host, np, path)),
            None => ServiceEndpoint::UnassignedNodePort,
        },
        Some((_, _, port)) => ServiceEndpoint::PortForwardHint {
            local: forward_local_port(port),
            port,
        },
        None => ServiceEndpoint::Unreadable,
    }
}

/// The port-forward hint wording. `target` is the already-rendered URL text --
/// plain for machine payloads, styled for human output -- so the wording cannot
/// drift between the two callers.
fn port_forward_hint_with(ns: &str, name: &str, local: u16, port: u16, target: &str) -> String {
    format!("kubectl -n {ns} port-forward svc/{name} {local}:{port}  then {target}")
}

/// Plain, machine-safe hint (no ANSI): used for the observability `Endpoint.note`
/// that `--json` serializes.
fn port_forward_hint(ns: &str, name: &str, local: u16, port: u16, path: &str) -> String {
    port_forward_hint_with(
        ns,
        name,
        local,
        port,
        &format!("http://localhost:{local}{path}"),
    )
}

/// The platform API service's port (`<fullname>-api`, `api.service.port` in the
/// chart). Owned here so the port-forward hint carries no bare literal.
const API_SERVICE_PORT: u16 = 8000;

/// Map the UI and api Service JSON + node host to the cluster's **API base**
/// endpoint through [`resolve_api_endpoint`], the resolver `discover_api_url`
/// uses. The row is never browsable, and degrades to a `note` when no URL
/// exists.
///
/// The notes are minted here rather than borrowed from `discovered_api_url` on
/// purpose: that speaks `cluster deploy`'s error vocabulary, where `--api-url`
/// is a real escape hatch. `cluster observability` has no such flag, so its
/// rows must never name it. Instead the row reports the true condition (both
/// Services missing) or hands back an actionable port-forward for the API
/// service -- plain text, since `--json` serializes this note.
fn api_base_endpoint(
    o: &CommonOpts,
    fullname: &ReleaseFullname,
    ui_svc_json: Option<&str>,
    api_svc_json: Option<&str>,
    host: Option<&str>,
) -> crate::observability::Endpoint {
    let row = |url, note| crate::observability::Endpoint {
        name: "Curie API".to_string(),
        url,
        note,
        browsable: false,
    };
    match resolve_api_endpoint(ui_svc_json, api_svc_json, host) {
        ApiEndpoint::UiProxy(url) | ApiEndpoint::ApiNodePort(url) => row(Some(url), None),
        ApiEndpoint::Unreadable => row(
            None,
            Some(format!(
                "services {} and {} not found",
                fullname.resource("ui"),
                fullname.resource("api")
            )),
        ),
        // ClusterIP / `--no-expose` (a supported install mode), an unassigned
        // nodePort, an unreadable service, or an unresolvable host still leave
        // a way in: port-forward the API service directly. The operator copies
        // and runs that line, so it must name the object the chart actually
        // rendered.
        ApiEndpoint::PortForward(_) => row(
            None,
            Some(port_forward_hint(
                &o.namespace,
                &fullname.resource("api"),
                API_SERVICE_PORT,
                API_SERVICE_PORT,
                "",
            )),
        ),
    }
}

/// Map one release service to an observability [`Endpoint`], degrading to a
/// `note` row (never a hard failure, never a message smuggled into `url`) when
/// the service is missing, unsettled, unreadable, or reachable only by a
/// port-forward.
fn service_surface(
    o: &CommonOpts,
    fullname: &ReleaseFullname,
    suffix: &str,
    name: &str,
    svc_json: Option<&str>,
    host: Option<&str>,
    api: bool,
) -> crate::observability::Endpoint {
    let svc_name = fullname.resource(suffix);
    let degraded = |note: String| crate::observability::Endpoint {
        name: name.to_string(),
        url: None,
        note: Some(note),
        browsable: false,
    };
    let Some(svc_json) = svc_json else {
        return degraded(format!("service {svc_name} not found"));
    };
    let Some(host) = host else {
        return degraded(format!(
            "could not determine a node host to reach service {svc_name}"
        ));
    };
    match resolve_service_endpoint(svc_json, host, api) {
        ServiceEndpoint::NodePortUrl(url) => crate::observability::Endpoint {
            name: name.to_string(),
            url: Some(url),
            note: None,
            browsable: true,
        },
        ServiceEndpoint::UnassignedNodePort => degraded(format!(
            "service {svc_name} is NodePort but exposes no nodePort yet"
        )),
        ServiceEndpoint::PortForwardHint { local, port } => degraded(port_forward_hint(
            &o.namespace,
            &svc_name,
            local,
            port,
            api_suffix_path(api),
        )),
        ServiceEndpoint::Unreadable => degraded(format!("could not read service {svc_name}")),
    }
}

/// Fetch one release service's JSON, or None when kubectl cannot read it.
pub(super) async fn fetch_service(
    o: &CommonOpts,
    fullname: &ReleaseFullname,
    suffix: &str,
) -> Option<String> {
    match run_capture(&svc_cmd(o, fullname, suffix)).await {
        Ok((true, out, _)) => Some(out),
        _ => None,
    }
}

/// The cluster tier's three observability surfaces (payload parity with local):
/// Console via the `ui` service, Langfuse via `langfuse-web`, and the API base
/// via [`resolve_api_endpoint`] over the `ui` and `api` services. Degrades per
/// endpoint; never hard-fails.
pub async fn cluster_observability_endpoints(
    opts: &CommonOpts,
) -> Vec<crate::observability::Endpoint> {
    // Deliberately `resolve_node_host()` (Option -> a degraded note), NOT
    // `cluster status`'s `discover_host()` (which fabricates `localhost` when
    // neither the kubeconfig server URL nor a node InternalIP is readable).
    // This twin's primary consumer is a coding agent reading `--json`
    // (ADR-0021/0038), and a `localhost` URL that will not resolve is worse for
    // it than an explicit note saying the host could not be determined. It also
    // matches the `resolve_node_host()`+Option pattern #360 set for every
    // URL-producing path (`discover_api_url`) and the `api_base_endpoint`
    // row. `cluster status` stays human-facing and keeps its display
    // convenience.
    //
    // Resolved once, before the fan-out: every service read and all three rows
    // must agree on the release's rendered name. This is a live path only --
    // `observability`'s `--dry-run` branch returns before reaching here.
    // `resolve_node_host()` needs no fullname, so it runs alongside the
    // resolution instead of behind it; only the service reads have to wait.
    let (fullname, host) = tokio::join!(
        release_fullname(&opts.namespace, &opts.release),
        resolve_node_host(),
    );
    let (ui_svc, langfuse_svc, api_svc) = tokio::join!(
        fetch_service(opts, &fullname, "ui"),
        fetch_service(opts, &fullname, "langfuse-web"),
        fetch_service(opts, &fullname, "api"),
    );
    vec![
        service_surface(
            opts,
            &fullname,
            "ui",
            "Curie Console",
            ui_svc.as_deref(),
            host.as_deref(),
            true,
        ),
        service_surface(
            opts,
            &fullname,
            "langfuse-web",
            "Langfuse UI (traces / cost / evals)",
            langfuse_svc.as_deref(),
            host.as_deref(),
            false,
        ),
        api_base_endpoint(
            opts,
            &fullname,
            ui_svc.as_deref(),
            api_svc.as_deref(),
            host.as_deref(),
        ),
    ]
}

/// The read-only commands `curie cluster observability` runs (and prints under
/// `--dry-run`).
///
/// A superset of what actually runs, not a 1:1 trace: `resolve_node_host` only
/// falls through to `nodes_cmd()` when `kubeconfig_host_cmd()` yields no host.
pub fn observability_commands(o: &CommonOpts, fullname: &ReleaseFullname) -> Vec<OpsCommand> {
    vec![
        kubeconfig_host_cmd(),
        nodes_cmd(),
        svc_cmd(o, fullname, "ui"),
        svc_cmd(o, fullname, "langfuse-web"),
        svc_cmd(o, fullname, "api"),
    ]
}

/// `cluster observability`: resolve the release's observability surfaces with
/// the same discovery `cluster status` does, and return them for `emit`.
///
/// Agent-first: a browser is opened only when the human passes `--open`, and
/// never under `--json`.
pub async fn observability(
    opts: CommonOpts,
    open: bool,
) -> Result<crate::observability::ObservabilityOutput> {
    if opts.dry_run {
        // No cluster call, so no discovery: the printed names follow the
        // chart's no-override rule and an override install renders them
        // differently. `dry_run_fullname` emits that caveat with the value.
        let fullname = dry_run_fullname(&opts.release);
        return Ok(crate::observability::ObservabilityOutput::DryRun(
            crate::ui::DryRunPlan {
                lines: observability_commands(&opts, &fullname)
                    .iter()
                    .map(|cmd| cmd.display())
                    .collect(),
            },
        ));
    }
    require_on_path("kubectl")?;
    let surfaces = cluster_observability_endpoints(&opts).await;
    let ui = crate::ui::ui();
    crate::observability::open_endpoints(&surfaces, open, ui.json()).await;
    // The cluster counterpart of the local tier's hint: stderr guidance, not
    // payload, since resolving a service says nothing about whether the release
    // is actually serving.
    ui.note("start these surfaces with `curie cluster up` if they are unreachable");
    Ok(crate::observability::ObservabilityOutput::Surfaces(
        surfaces,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::ops::testsupport::*;

    #[test]
    fn unresolved_context_message_error_reuses_status_diagnosis_and_fix() {
        for available in [vec![], vec!["pin-ctx".into(), "other-ctx".into()]] {
            let expected = unresolved_context_error(false, false, false, &available).unwrap();
            let error = anyhow::anyhow!("dial tcp [::1]:8080: connect: connection refused")
                .context("could not inspect Helm state");
            let actual = cluster_message_context_error(error, false, &available);
            let diagnosis = actual
                .chain()
                .find_map(|cause| cause.downcast_ref::<crate::exit::CliError>())
                .expect("shared structured diagnosis");
            assert_eq!(diagnosis.message, expected.message);
            assert_eq!(diagnosis.fix, expected.fix);
            assert_eq!(diagnosis.class, expected.class);
            assert_eq!(
                crate::exit::classify(&actual),
                (expected.class, expected.fix.clone())
            );
            assert_eq!(
                crate::exit::present_error(&actual),
                (expected.message, expected.fix)
            );
        }
    }

    #[test]
    fn unresolved_context_message_error_preserves_resolved_and_nonconnectivity_failures() {
        for (resolved, message) in [
            (true, "dial tcp [::1]:8080: connect: connection refused"),
            (false, "Error from server (Forbidden): deployments.apps is forbidden"),
            (false, "Error: Kubernetes cluster unreachable: Unauthorized"),
            (false, "Error: Kubernetes cluster unreachable: getting credentials: exec: executable missing"),
            (false, "kubectl not found on PATH"),
            (false, "malformed Helm release list JSON"),
            (false, "release has not converged"),
        ] {
            let error = anyhow::anyhow!(message).context("message bootstrap");
            let original = format!("{error:#}");
            let actual = cluster_message_context_error(error, resolved, &[]);
            assert_eq!(format!("{actual:#}"), original);
            assert!(!actual.to_string().contains("no Kubernetes context"));
        }
        for (resolved, helm_ok, pods_listed) in [
            (true, false, false),
            (false, true, false),
            (false, false, true),
        ] {
            assert!(unresolved_context_error(resolved, helm_ok, pods_listed, &[]).is_none());
        }
    }

    fn complete_teardown(
        helm: HelmOutcome,
        sweep: SweepOutcome,
        helm_err: &str,
        sweep_err: &str,
        o: &CommonOpts,
    ) -> anyhow::Result<ClusterDownOutput> {
        teardown_result(
            helm,
            HookOutcome::NoMatch,
            sweep,
            helm_err,
            "",
            sweep_err,
            o,
        )
    }

    // #707 ownership-aware teardown. `down` deletes only the namespaces THIS
    // release created (carrying the release-scoped ownership label `up` stamped),
    // instead of the old hardcoded `curie agent-sandbox-system` literal sweep.
    // A pre-existing (unlabeled) namespace is left untouched.
    #[test]
    fn down_deletes_only_release_owned_namespaces_by_label() {
        let cmds = down_commands(&common_distinct_release());
        assert_eq!(cmds.len(), 2);
        assert_eq!(cmds[0].display(), "helm uninstall prod-release -n agent-ns");
        let sweep = cmds[1].display();
        // Label-selector-scoped delete keyed on THIS release's ownership labels.
        // #1654: the selector is the conjunction of release name AND install
        // namespace, so it cannot reach another release's namespaces.
        assert_eq!(
            sweep,
            "kubectl delete namespace -l curietech.ai/created-by=prod-release,curietech.ai/created-in=agent-ns --ignore-not-found --timeout=300s"
        );
        // Negative case: the pre-existing shared namespace is no longer an
        // unconditional delete target (that would strand pre-existing state).
        assert!(!sweep.contains("agent-sandbox-system"), "{sweep}");
        // ignore-not-found preserved so a partial teardown stays re-runnable.
        assert!(sweep.contains("--ignore-not-found"), "{sweep}");
    }

    // #4017: the owned-namespace sweep carries a bounded wait. A stuck
    // finalizer must not hang `cluster down`, and the command must not clear
    // finalizers or force the delete (#707, #767, #768).
    #[test]
    fn down_sweep_command_carries_a_300s_bound() {
        let cmds = down_commands(&common_distinct_release());
        let sweep = cmds[1].display();
        assert!(sweep.contains("--timeout=300s"), "{sweep}");
        assert!(sweep.contains("--ignore-not-found"), "{sweep}");
        assert!(
            sweep.contains("curietech.ai/created-by=prod-release,curietech.ai/created-in=agent-ns"),
            "{sweep}"
        );
        assert!(!sweep.contains("finalize"), "{sweep}");
        assert!(!sweep.contains("--force"), "{sweep}");
    }

    // #4017: a successful sweep is not a wait expiry, and an empty remainder
    // is not either. Only a failed sweep that left namespaces behind expires.
    // The message names what is still there; it must not claim a finalizer
    // was removed (#707, #767, #768).
    #[test]
    fn owned_namespace_wait_expires_only_for_a_failed_sweep_with_namespaces_left() {
        assert!(
            !owned_namespace_wait_expired(true, 3),
            "a successful sweep is not a wait expiry"
        );
        assert!(!owned_namespace_wait_expired(false, 0));
        assert!(owned_namespace_wait_expired(false, 1));
        assert!(sweep_wait_expired(
            "error: timed out waiting for the condition on namespaces/agent-ns"
        ));
        assert!(!sweep_wait_expired(
            "Error: namespaces is forbidden: User \"x\" cannot delete resource \"namespaces\""
        ));
        // `i/o timeout` is a connectivity failure, not kubectl's delete wait.
        assert!(!sweep_wait_expired("dial tcp: i/o timeout"));
        let resume = "kubectl delete namespace -l curietech.ai/created-by=prod-release,curietech.ai/created-in=agent-ns --ignore-not-found --timeout=300s";
        let message = format_owned_namespace_wait(
            &[OwnedNamespaceWait {
                name: "agent-ns".into(),
                phase: "Terminating".into(),
                conditions: "NamespaceFinalizersRemaining=True".into(),
                objects: "ConfigMap (1): hold".into(),
                controller_owned: false,
            }],
            resume,
        );
        assert!(message.contains("agent-ns"), "{message}");
        assert!(message.contains("Terminating"), "{message}");
        assert!(
            message.contains("NamespaceFinalizersRemaining=True"),
            "{message}"
        );
        assert!(message.contains("ConfigMap"), "{message}");
        assert!(message.contains("hold"), "{message}");
        assert!(message.contains("--timeout=300s"), "{message}");
        assert!(!message.contains("finalizer removed"), "{message}");
    }

    // #5735: the extension classifier accepts only the residue the namespace
    // controller removes itself. Names are anonymized from the release-QA shape.
    #[test]
    fn controller_owned_residue_only_accepts_the_observed_shape_and_rejects_holds() {
        let conditions = "NamespaceDeletionDiscoveryFailure=False, NamespaceDeletionGroupVersionParsingFailure=False, NamespaceDeletionContentFailure=False, NamespaceContentRemaining=False, NamespaceFinalizersRemaining=False";
        let observed = [
            ("ConfigMap", "kube-root-ca.crt"),
            ("EndpointSlice", "svc-a"),
            ("Endpoints", "svc-a"),
            ("Event", "evt-a"),
        ];
        assert!(controller_owned_residue_only(
            "Terminating",
            conditions,
            &observed,
            true
        ));
        assert!(controller_owned_residue_only(
            "Terminating",
            conditions,
            &[],
            true
        ));
        assert!(!controller_owned_residue_only(
            "Terminating",
            conditions,
            &[("Pod", "web")],
            true
        ));
        assert!(!controller_owned_residue_only(
            "Terminating",
            conditions,
            &[("PersistentVolumeClaim", "data")],
            true
        ));
        assert!(!controller_owned_residue_only(
            "Terminating",
            conditions,
            &[("ConfigMap", "hold")],
            true
        ));
        assert!(!controller_owned_residue_only(
            "Terminating",
            "NamespaceDeletionContentFailure=True",
            &observed,
            true
        ));
        assert!(!controller_owned_residue_only(
            "Terminating",
            "NamespaceFinalizersRemaining=True",
            &observed,
            true
        ));
        assert!(!controller_owned_residue_only(
            "Active", conditions, &observed, true
        ));
        assert!(!controller_owned_residue_only(
            "Terminating",
            conditions,
            &observed,
            false
        ));
        assert!(!controller_owned_residue_only(
            "Terminating",
            "NamespaceFinalizersRemaining=Yes",
            &observed,
            true
        ));
        assert!(controller_owned_residue_only(
            "Terminating",
            "NamespaceFinalizersRemaining=Unknown",
            &[],
            true
        ));
    }

    // #5735: admission matches built-in API identities and rejects inventory
    // that omits a field, lies about its namespace, or uses a condition status
    // outside the Kubernetes enum. A custom group cannot qualify by copying a
    // built-in kind string. A poll reads membership without phase or conditions.
    #[test]
    fn controller_owned_residue_rejects_custom_groups_and_masked_fields() {
        assert_eq!(
            built_in_controller_identity("events"),
            Some(("v1", "Event"))
        );
        assert_eq!(
            built_in_controller_identity("events.events.k8s.io"),
            Some(("events.k8s.io/v1", "Event"))
        );
        assert_eq!(
            built_in_controller_identity("endpoints"),
            Some(("v1", "Endpoints"))
        );
        assert_eq!(
            built_in_controller_identity("endpointslices.discovery.k8s.io"),
            Some(("discovery.k8s.io/v1", "EndpointSlice"))
        );
        assert_eq!(
            built_in_controller_identity("configmaps"),
            Some(("v1", "ConfigMap"))
        );
        assert_eq!(
            built_in_controller_identity("endpointslices"),
            Some(("discovery.k8s.io/v1", "EndpointSlice"))
        );
        assert_eq!(built_in_controller_identity("events.example.com"), None);
        assert_eq!(built_in_controller_identity("widgets.example.com"), None);
        assert_eq!(built_in_controller_identity("pods"), None);

        let event = r#"{"apiVersion":"v1","kind":"List","items":[{"apiVersion":"v1","kind":"Event","metadata":{"name":"evt-a","namespace":"agent-ns"}}]}"#;
        assert_eq!(
            parse_namespace_inventory(event, "agent-ns", "events").expect("core Event"),
            vec![("Event".to_string(), "evt-a".to_string())]
        );
        assert!(parse_namespace_inventory(event, "other-ns", "events").is_err());
        assert!(parse_namespace_inventory(
            r#"{"apiVersion":"v1","kind":"List","items":[{"apiVersion":"example.com/v1","kind":"Event","metadata":{"name":"evt-a","namespace":"agent-ns"}}]}"#,
            "agent-ns",
            "events",
        )
        .is_err());
        assert!(parse_namespace_inventory(
            r#"{"apiVersion":"v1","kind":"List","items":[{"apiVersion":"events.k8s.io/v1","kind":"Event","metadata":{"name":"evt-a","namespace":"agent-ns"}}]}"#,
            "agent-ns",
            "events",
        )
        .is_err());
        assert_eq!(
            parse_namespace_inventory(
                r#"{"apiVersion":"v1","kind":"List","items":[{"apiVersion":"events.k8s.io/v1","kind":"Event","metadata":{"name":"evt-a","namespace":"agent-ns"}}]}"#,
                "agent-ns",
                "events.events.k8s.io",
            )
            .expect("events.k8s.io Event"),
            vec![("Event".to_string(), "evt-a".to_string())]
        );
        assert_eq!(
            parse_namespace_inventory(
                r#"{"apiVersion":"v1","kind":"List","items":[{"apiVersion":"discovery.k8s.io/v1","kind":"EndpointSlice","metadata":{"name":"svc-a","namespace":"agent-ns"}}]}"#,
                "agent-ns",
                "endpointslices",
            )
            .expect("EndpointSlice"),
            vec![("EndpointSlice".to_string(), "svc-a".to_string())]
        );
        assert!(parse_namespace_inventory(
            r#"{"apiVersion":"v1","kind":"List","items":[{"apiVersion":"v1","kind":"Pod","metadata":{"name":"web","namespace":"agent-ns"}}]}"#,
            "other-ns",
            "pods",
        )
        .is_err());
        assert!(parse_namespace_inventory(
            r#"{"apiVersion":"v1","kind":"List","items":[{"kind":"Event","metadata":{"name":"evt-a","namespace":"agent-ns"}}]}"#,
            "agent-ns",
            "events",
        )
        .is_err());
        assert!(parse_namespace_inventory(
            r#"{"kind":"List","items":[{"kind":"Event"}]}"#,
            "agent-ns",
            "events",
        )
        .is_err());
        assert!(parse_namespace_inventory(
            r#"{"apiVersion":"v1","kind":"PodList","items":[]}"#,
            "agent-ns",
            "pods",
        )
        .is_err());
        assert!(parse_namespace_inventory(
            r#"{"apiVersion":"v1","kind":"List","items":["evt-a"]}"#,
            "agent-ns",
            "events",
        )
        .is_err());
        let custom = parse_namespace_inventory(
            r#"{"apiVersion":"v1","kind":"List","items":[{"apiVersion":"example.com/v1","kind":"Event","metadata":{"name":"custom-evt","namespace":"agent-ns"}}]}"#,
            "agent-ns",
            "widgets.example.com",
        )
        .expect("a custom object is still named");
        assert_eq!(
            custom,
            vec![("Event".to_string(), "custom-evt".to_string())]
        );
        assert!(built_in_controller_identity("widgets.example.com").is_none());

        assert!(parse_owned_namespace_list(
            r#"{"apiVersion":"v1","kind":"List","items":[{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"agent-ns"},"status":{"conditions":[]}}]}"#
        )
        .is_err());
        assert!(parse_owned_namespace_list(
            r#"{"apiVersion":"v1","kind":"List","items":[{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"agent-ns"},"status":{"phase":"Terminating","conditions":[{"type":"NamespaceFinalizersRemaining"}]}}]}"#
        )
        .is_err());
        assert!(parse_owned_namespace_list(
            r#"{"apiVersion":"v1","kind":"List","items":[{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"agent-ns"},"status":{"phase":"Terminating","conditions":[{"type":"NamespaceFinalizersRemaining","status":"Yes"}]}}]}"#
        )
        .is_err());
        assert!(parse_owned_namespace_list(
            r#"{"apiVersion":"v1","kind":"List","items":[{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"agent-ns"},"status":{"phase":"Terminating"}}]}"#
        )
        .is_err());
        let empty_conditions = parse_owned_namespace_list(
            r#"{"apiVersion":"v1","kind":"List","items":[{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"agent-ns"},"status":{"phase":"Terminating","conditions":[]}}]}"#,
        )
        .expect("an empty condition array is readable");
        assert_eq!(empty_conditions[0].conditions, "none");
        let membership = parse_owned_namespace_membership(
            r#"{"apiVersion":"v1","kind":"List","items":[{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"renamed-ns","phase":"Active"}}]}"#,
        )
        .expect("a poll does not need a phase or conditions");
        assert_eq!(membership, vec!["renamed-ns".to_string()]);
        assert!(parse_owned_namespace_list(
            r#"{"apiVersion":"v1","kind":"List","items":[{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"renamed-ns"}}]}"#
        )
        .is_err());
        assert!(parse_namespaced_resources("events\nwidgets.example.com\n").is_ok());
        assert!(parse_namespaced_resources("not a resource\n").is_err());
        assert!(parse_namespaced_resources("\n").is_err());
    }

    fn sample_namespace_wait(name: &str) -> OwnedNamespaceWait {
        OwnedNamespaceWait {
            name: name.to_string(),
            phase: "Terminating".to_string(),
            conditions: "none".to_string(),
            objects: "Event (1): evt-a".to_string(),
            controller_owned: true,
        }
    }

    // The post-timeout deadline stays closed at an equal instant. A late empty
    // admission is not Ready, and a late poll does not succeed or replace the
    // set that was accepted while the deadline was open.
    #[test]
    fn late_namespace_evidence_does_not_admit_or_replace_the_set() {
        let now = tokio::time::Instant::now();
        let open = now + std::time::Duration::from_nanos(1);
        assert!(!post_timeout_open(now, now));
        assert!(post_timeout_open(now, open));

        let late_empty = finish_diagnosis(Diagnosis::Ready(Vec::new()), now, now);
        assert!(
            matches!(late_empty, Diagnosis::Unreadable { rows } if rows.is_empty()),
            "a late empty admission must not be Ready"
        );
        let open_empty = finish_diagnosis(Diagnosis::Ready(Vec::new()), now, open);
        assert!(matches!(
            open_empty,
            Diagnosis::Ready(rows) if rows.is_empty()
        ));

        let late_ready = finish_diagnosis(
            Diagnosis::Ready(vec![sample_namespace_wait("agent-ns")]),
            now,
            now,
        );
        match late_ready {
            Diagnosis::Unreadable { rows } => {
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].name, "agent-ns");
            }
            Diagnosis::Ready(_) => panic!("a late qualifying admission must not stay Ready"),
        }

        let late_empty_poll = accept_poll_membership(
            vec![sample_namespace_wait("agent-ns")],
            Some(Vec::new()),
            now,
            now,
            now,
        );
        match late_empty_poll {
            PollStep::Expired { rows } => assert_eq!(rows[0].name, "agent-ns"),
            PollStep::Removed { .. } => panic!("a late empty poll must not succeed"),
            PollStep::Continue { .. } => panic!("a late empty poll must not be applied"),
        }

        let late_rename = accept_poll_membership(
            vec![sample_namespace_wait("agent-ns")],
            Some(vec!["renamed-ns".to_string()]),
            now,
            now,
            now,
        );
        match late_rename {
            PollStep::Expired { rows } => {
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].name, "agent-ns");
            }
            PollStep::Removed { .. } => panic!("a late membership must not succeed"),
            PollStep::Continue { rows } => {
                panic!("a late membership replaced the set with {}", rows[0].name)
            }
        }

        let open_empty_poll = accept_poll_membership(
            vec![sample_namespace_wait("agent-ns")],
            Some(Vec::new()),
            now,
            open,
            now,
        );
        assert!(matches!(open_empty_poll, PollStep::Removed { .. }));

        let open_rename = accept_poll_membership(
            vec![sample_namespace_wait("agent-ns")],
            Some(vec!["renamed-ns".to_string()]),
            now,
            open,
            now,
        );
        match open_rename {
            PollStep::Continue { rows } => {
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].name, "renamed-ns");
            }
            PollStep::Removed { .. } => panic!("an in-deadline rename is not removal"),
            PollStep::Expired { .. } => panic!("an in-deadline rename is not expiry"),
        }

        let failed = accept_poll_membership(
            vec![sample_namespace_wait("agent-ns")],
            None,
            now,
            open,
            now,
        );
        match failed {
            PollStep::Continue { rows } => assert_eq!(rows[0].name, "agent-ns"),
            PollStep::Removed { .. } => panic!("a failed read is not an empty sweep"),
            PollStep::Expired { .. } => panic!("a failed read inside the deadline keeps polling"),
        }
    }

    // #1654 cross-release teardown scope. Two independent Curie installs on one
    // cluster normally BOTH take the default release name `curie` and differ
    // only in their install namespace, so a sweep selector keyed on the release
    // name alone matched the OTHER install's namespaces and deleted them
    // (observed live: `agent-sandbox-system` stamped `created-by=curie` while
    // annotated `meta.helm.sh/release-namespace: curie-other`, swept by an
    // unrelated release's `cluster down`, killing a running bot).
    //
    // Modeled BEHAVIORALLY rather than by string comparison: stamp release B's
    // namespace, build release A's sweep selector, then evaluate that selector
    // against those labels the way kubectl would. A FAILURE on the first
    // assertion means release A's teardown can delete a namespace release B
    // created -- the #1654 defect itself, which is what dropping `created-in`
    // from either the stamp or the selector reintroduces. The second assertion
    // is the anti-vacuity control: a selector that matched nothing at all would
    // also pass the first one, so release A must still sweep its OWN namespace.
    #[test]
    fn down_selector_never_matches_another_releases_namespace() {
        // Release B: name `curie`, installed into `curie-other`, and it created
        // the shared-looking `agent-sandbox-system`.
        let b = CommonOpts {
            namespace: "curie-other".into(),
            release: "curie".into(),
            dry_run: false,
        };
        let b_stamp = ownership_label_commands(
            &ns_common(&b, "agent-sandbox-system", false),
            &b.namespace,
            false,
        );
        assert_eq!(b_stamp.len(), 1);
        let b_labels = parse_stamped_labels(&b_stamp[0]);

        // Release A: the SAME release name, installed into a different
        // namespace. Its teardown sweep must not reach release B's namespace.
        let a = CommonOpts {
            namespace: "curie-a".into(),
            release: "curie".into(),
            dry_run: false,
        };
        let a_sweep = down_commands(&a);
        let a_terms = parse_selector_terms(&a_sweep[1]);
        assert!(
            !selector_matches(&a_terms, &b_labels),
            "release A's sweep selector {a_terms:?} must NOT match release B's namespace labels \
             {b_labels:?}; matching means one install's `cluster down` deletes another live \
             install's namespaces (#1654)"
        );

        // Anti-vacuity: release A must still sweep a namespace A itself created.
        let a_stamp = ownership_label_commands(
            &ns_common(&a, "agent-sandbox-system", false),
            &a.namespace,
            false,
        );
        assert_eq!(a_stamp.len(), 1);
        let a_labels = parse_stamped_labels(&a_stamp[0]);
        assert!(
            selector_matches(&a_terms, &a_labels),
            "release A's sweep selector {a_terms:?} must still match its OWN stamp {a_labels:?}; \
             a selector that matches nothing is not a fix"
        );
    }

    // #707 code-reviewer finding A2: `agent-sandbox-system` is chart-conditional
    // (created only when `agentSandbox.controller.deploy` is true), so under a
    // `--set agentSandbox.controller.deploy=false` release it is absent both
    // BEFORE and AFTER the helm install. `up()` gates the actual stamp attempt
    // on `should_stamp_ownership(existed_before, exists_after)`, re-probed AFTER
    // `cmds` executes -- this is the pure decision table that gate encodes, unit
    // tested directly since `up()` itself needs a live cluster to exercise.
    #[test]
    fn should_stamp_ownership_only_when_created_by_this_run() {
        // Created by this run: absent before, present after -> stamp.
        assert!(
            should_stamp_ownership(false, true),
            "a namespace this run created must be stamped"
        );
        // Pre-existing: present before (and therefore still present after) ->
        // never stamp, regardless of the post-install probe.
        assert!(
            !should_stamp_ownership(true, true),
            "a pre-existing namespace must never be stamped"
        );
        // controller.deploy=false: absent before AND still absent after -- the
        // chart never created it (e.g. agent-sandbox-system with the sandbox
        // controller subchart disabled). Must not stamp: `kubectl label
        // namespace <missing>` would fail and break `up`.
        assert!(
            !should_stamp_ownership(false, false),
            "a namespace the chart never created must not be stamped"
        );
    }

    // #767 fail-forward teardown (aggregation hardened by #768). PRODUCTION
    // SYMBOLS: two pure functions plus three small enums so `cluster down` runs
    // both teardown steps to completion and then decides the exit from the
    // combined result, instead of bailing the instant `helm uninstall` returns a
    // non-"not found" nonzero exit:
    //
    //   enum HelmOutcome { Removed, Absent, Failed }
    //   enum SweepOutcome { Removed, NoMatch, Failed }
    //   enum TeardownStep { HelmUninstall, NamespaceSweep }  // derive Debug, PartialEq, Eq
    //   fn outstanding_steps(helm: HelmOutcome, sweep: SweepOutcome) -> Vec<TeardownStep>
    //   fn resume_command(remaining: &[TeardownStep], o: &CommonOpts) -> String
    //
    // `outstanding_steps` is the pure decision function: Removed/Absent helm is
    // done, Failed helm leaves HelmUninstall outstanding; Removed/NoMatch sweep
    // is done, Failed sweep leaves NamespaceSweep outstanding; order is
    // HelmUninstall before NamespaceSweep (matching `down_commands` order).
    // `resume_command` maps the outstanding steps back to the matching
    // `down_commands(o)` entries. When BOTH steps are outstanding it emits the
    // HELM UNINSTALL FIRST, then the namespace sweep: helm first because Helm's
    // release metadata lives as Secrets inside the release namespace, so
    // sweeping first would destroy it and orphan the chart's cluster-scoped
    // resources. #768: the two commands are still run unconditionally (never
    // gated behind "&&", which would let a repeated helm failure block the
    // sweep), but each command's own exit status is now captured into a shell
    // variable ($?), and the resume line ends with a boolean expression that is
    // nonzero unless BOTH captured statuses were 0 -- fixing the old "; " join's
    // silent-exit-0-on-helm-failure bug without reintroducing the "&&" fail-hard
    // hazard.

    // AC: an exact resumable cleanup command is surfaced. `resume_command`
    // renders the exact copy-pasteable line for a helm-only remainder.
    #[test]
    fn resume_command_helm_only_is_the_exact_uninstall_line() {
        let o = common_distinct_release();
        let cmd = resume_command(&[TeardownStep::HelmUninstall], &o);
        assert_eq!(cmd, "helm uninstall prod-release -n agent-ns");
    }

    // AC (preserves #707): a sweep-only remainder renders the exact
    // ownership-label-scoped delete, never an unscoped `delete namespace`.
    #[test]
    fn resume_command_sweep_only_is_label_scoped() {
        let o = common_distinct_release();
        let cmd = resume_command(&[TeardownStep::NamespaceSweep], &o);
        assert_eq!(
            cmd,
            "kubectl delete namespace -l curietech.ai/created-by=prod-release,curietech.ai/created-in=agent-ns --ignore-not-found --timeout=300s"
        );
        // #707 ownership-scope invariant: the sweep stays keyed on THIS release's
        // label and is never widened to an unconditional namespace delete.
        assert!(
            cmd.contains("curietech.ai/created-by=prod-release,curietech.ai/created-in=agent-ns"),
            "{cmd}"
        );
        assert!(
            !cmd.contains("delete namespace prod-release"),
            "must never be an unscoped delete: {cmd}"
        );
        // ignore-not-found preserved so the resume stays re-runnable.
        assert!(cmd.contains("--ignore-not-found"), "{cmd}");
    }

    // AC + review (#768 aggregation): both steps outstanding -> the HELM
    // UNINSTALL FIRST, then the namespace sweep, both run unconditionally, with
    // each captured exit status aggregated into a nonzero-unless-both-succeeded
    // trailing expression. Ordering rationale: Helm stores its release metadata
    // as Secrets inside the release namespace, and the chart owns cluster-scoped
    // resources (ClusterRole/ClusterRoleBinding); sweeping the namespace first
    // would destroy that metadata, the subsequent helm uninstall would report
    // "not found", and those cluster-scoped resources would be orphaned.
    // Aggregation rationale: a plain "; " join runs both commands unconditionally
    // but only returns the LAST command's exit status, so a helm failure
    // followed by a successful sweep silently reads as exit 0. A " && " join
    // would fix the status but let a repeated helm failure short-circuit and
    // block the compute-stopping sweep, so it is explicitly rejected. The
    // wrapper here keeps both commands unconditional and only combines their
    // CAPTURED statuses afterward.
    #[test]
    fn resume_command_both_runs_both_steps_helm_first() {
        let o = common_distinct_release();
        let cmd = resume_command(
            &[TeardownStep::HelmUninstall, TeardownStep::NamespaceSweep],
            &o,
        );
        let helm_cmd = "helm uninstall prod-release -n agent-ns";
        let sweep_cmd =
            "kubectl delete namespace -l curietech.ai/created-by=prod-release,curietech.ai/created-in=agent-ns --ignore-not-found --timeout=300s";
        assert_eq!(
            cmd,
            format!(
                "{helm_cmd}; s1=$?; {sweep_cmd}; s2=$?; [ \"$s1\" -eq 0 ] && [ \"$s2\" -eq 0 ]"
            )
        );
        // The helm uninstall must appear BEFORE the sweep, so Helm's release
        // metadata (in the release namespace) survives long enough for helm to
        // remove the chart-owned cluster-scoped resources.
        let helm_at = cmd.find("helm uninstall").expect("helm present");
        let sweep_at = cmd.find("kubectl delete namespace").expect("sweep present");
        assert!(
            helm_at < sweep_at,
            "helm uninstall must run before the sweep: {cmd}"
        );
        // The two commands themselves are joined by a plain "; " immediately
        // followed by capturing their own exit status -- NOT " && " -- so a
        // repeated helm failure can never short-circuit and block the sweep.
        assert!(
            cmd.starts_with(&format!("{helm_cmd}; s1=$?; {sweep_cmd}; s2=$?;")),
            "helm and the sweep must both run unconditionally, not gated behind &&: {cmd}"
        );
        // The trailing "&&" combines two `[ ... -eq 0 ]` tests over the ALREADY
        // captured statuses; it does not gate whether the sweep runs, only
        // whether the whole line's own exit status reports both as successful.
        assert!(
            cmd.ends_with("[ \"$s1\" -eq 0 ] && [ \"$s2\" -eq 0 ]"),
            "the resume line's own exit status must aggregate both captured statuses: {cmd}"
        );
        // The sweep half stays label-scoped even when combined with helm.
        assert!(
            cmd.contains("curietech.ai/created-by=prod-release,curietech.ai/created-in=agent-ns"),
            "{cmd}"
        );
        assert!(cmd.contains("--ignore-not-found"), "{cmd}");
    }

    // Nothing remaining -> nothing to resume -> the empty string.
    #[test]
    fn resume_command_empty_remainder_is_empty_string() {
        let o = common_distinct_release();
        assert_eq!(resume_command(&[], &o), "");
    }

    // AC: helm-uninstall failure no longer aborts before the sweep. The decision
    // table proves the sweep runs (and is scored) even when helm failed, and
    // that a swept-but-helm-stale run surfaces only the helm step as outstanding.
    #[test]
    fn outstanding_steps_decision_table() {
        use TeardownStep::*;

        // Happy path: helm removed, sweep clean -> nothing outstanding.
        assert_eq!(
            outstanding_steps(
                HelmOutcome::Removed,
                HookOutcome::NoMatch,
                SweepOutcome::Removed
            ),
            Vec::<TeardownStep>::new()
        );
        // Already-absent release, sweep clean -> still nothing outstanding.
        assert_eq!(
            outstanding_steps(
                HelmOutcome::Absent,
                HookOutcome::NoMatch,
                SweepOutcome::Removed
            ),
            Vec::<TeardownStep>::new()
        );
        // Fail-forward win: helm failed but the sweep removed the namespaces
        // (compute stopped); only the stale helm release record remains.
        assert_eq!(
            outstanding_steps(
                HelmOutcome::Failed,
                HookOutcome::NoMatch,
                SweepOutcome::Removed
            ),
            vec![HelmUninstall]
        );
        // Nothing could be removed; the API server is still unreachable.
        assert_eq!(
            outstanding_steps(
                HelmOutcome::Failed,
                HookOutcome::NoMatch,
                SweepOutcome::Failed
            ),
            vec![HelmUninstall, NamespaceSweep]
        );
        // Helm removed but the sweep failed -> only the sweep is outstanding.
        assert_eq!(
            outstanding_steps(
                HelmOutcome::Removed,
                HookOutcome::NoMatch,
                SweepOutcome::Failed
            ),
            vec![NamespaceSweep]
        );
        // #768: a zero-match sweep (pre-existing namespace, never labeled by
        // #707) is a completed step, same as an actual removal -- there is
        // nothing left for THIS step to do, so it must not be outstanding.
        assert_eq!(
            outstanding_steps(
                HelmOutcome::Removed,
                HookOutcome::NoMatch,
                SweepOutcome::NoMatch
            ),
            Vec::<TeardownStep>::new()
        );
        // #768: helm failed and the sweep matched nothing -> only the helm
        // record is outstanding; the sweep is done (there was nothing to sweep),
        // but critically it did NOT stop any compute, unlike the Removed case
        // above.
        assert_eq!(
            outstanding_steps(
                HelmOutcome::Failed,
                HookOutcome::NoMatch,
                SweepOutcome::NoMatch
            ),
            vec![HelmUninstall]
        );
    }

    // #767 fail-forward HARDENING. PRODUCTION SYMBOLS: a connectivity
    // classifier and the pure teardown-result decision that `down()` calls
    // AFTER running both teardown steps and capturing their outcomes plus
    // stderr:
    //
    //   fn is_connectivity_failure(stderr: &str) -> bool
    //   fn teardown_result(
    //       helm: HelmOutcome,
    //       sweep: SweepOutcome,
    //       helm_err: &str,
    //       sweep_err: &str,
    //       o: &CommonOpts,
    //   ) -> anyhow::Result<ClusterDownOutput>
    //
    // `is_connectivity_failure` lower-cases stderr and matches only concrete
    // network signatures (connection refused, tls handshake, no route to
    // host, i/o timeout, network is unreachable, could not connect, dial tcp,
    // connection reset, context deadline exceeded, and -- since a kubectl call
    // site started classifying with it in #1351 -- client-go's own "connection
    // to the server" refusal wording). Bare "unreachable" and
    // "timeout" are deliberately excluded: Helm wraps permanent
    // auth/exec-plugin/kubeconfig errors as `Kubernetes cluster unreachable:
    // ...`, so that generic prefix alone is not a reliable transient signal.
    // Permanent errors (forbidden, rbac, unauthorized, invalid, not
    // authorized) stay false so they are never mislabeled retryable.
    // `teardown_result` is the pure decision: an empty remainder returns
    // Ok(Down{release_was_absent}); otherwise it builds the resume command (via
    // resume_command), composes it INTO the message so the human Display carries
    // it (P1: `main` renders Display and drops the fix), attaches it as the fix for
    // `--json`, and tags the exit class Transient IFF an outstanding failed step's
    // stderr is a connectivity failure, else a plain Failure (P2).

    // P2: recognized connectivity stderrs are transient (retryable).
    #[test]
    fn is_connectivity_failure_true_for_unreachable_markers() {
        assert!(is_connectivity_failure(
            "Kubernetes cluster unreachable: Get \"https://h:6443/version\": net/http: TLS handshake timeout"
        ));
        assert!(is_connectivity_failure(
            "dial tcp 1.2.3.4:6443: connect: connection refused"
        ));
        assert!(is_connectivity_failure("i/o timeout"));
        assert!(is_connectivity_failure("no route to host"));
    }

    // #1351: kubectl's own refusal wording, verbatim as kubectl v1.36.2 wrote it
    // to stderr against an unreachable apiserver during this ticket's live
    // reproduction. client-go separates the words, so the "connection refused"
    // marker above never appears in it and every unreadable-cluster kubectl read
    // classified as a permanent Failure until the "connection to the server"
    // marker was added.
    #[test]
    fn is_connectivity_failure_true_for_kubectls_own_refusal_wording() {
        assert!(is_connectivity_failure(
            "The connection to the server localhost:8080 was refused - did you specify the right host or port?"
        ));
    }

    // P2: permanent failures (RBAC, authz, invalid) are NOT connectivity, so they
    // must classify as a plain Failure, never a retryable transient.
    #[test]
    fn is_connectivity_failure_false_for_permanent_errors() {
        assert!(!is_connectivity_failure(
            "Error: query: failed to query with labels: namespaces is forbidden: User cannot list resource"
        ));
        assert!(!is_connectivity_failure("Error: rbac: access denied"));
        assert!(!is_connectivity_failure("error: You must be logged in"));
        assert!(!is_connectivity_failure(""));
    }

    // Codex P2: Helm wraps permanent errors (auth, exec-plugin, kubeconfig) as
    // "Kubernetes cluster unreachable: ...", so the bare "unreachable"/"timeout"
    // prefix is NOT a reliable transient signal. Only concrete network signatures
    // (connection refused, tls handshake, no route to host, i/o timeout, dial tcp,
    // network is unreachable, connection reset, context deadline exceeded) count;
    // a permanent error wearing Helm's generic prefix must classify FALSE.
    #[test]
    fn is_connectivity_failure_false_for_helm_wrapped_permanent_errors() {
        // Auth exec-plugin failure wrapped by Helm's generic prefix.
        assert!(!is_connectivity_failure(
            "Error: Kubernetes cluster unreachable: Get \"https://h:6443/version\": getting credentials: exec plugin: exec: \"gke-gcloud-auth-plugin\": executable file not found in $PATH"
        ));
        // RBAC/authz failure wrapped by Helm's generic prefix.
        assert!(!is_connectivity_failure(
            "Error: Kubernetes cluster unreachable: namespaces is forbidden: User cannot list resource \"namespaces\""
        ));
        // Bare unreachable with no concrete network signature at all.
        assert!(!is_connectivity_failure(
            "Error: Kubernetes cluster unreachable"
        ));
    }

    // Review: a host that does not RESOLVE is a deterministic configuration error
    // (a bad kubeconfig hostname), not a transient network blip. Retrying cannot
    // fix it, so it must classify FALSE even though the stderr also carries the
    // "dial tcp" marker; otherwise automation retries forever instead of fixing
    // the context.
    #[test]
    fn is_connectivity_failure_false_for_permanent_host_resolution_errors() {
        assert!(!is_connectivity_failure(
            "Error: Kubernetes cluster unreachable: Get \"https://bad-host:6443/version\": dial tcp: lookup bad-host: no such host"
        ));
        assert!(!is_connectivity_failure(
            "dial tcp: lookup bad-host on 127.0.0.53:53: no such host"
        ));
    }

    // #1230: a CLI that rejects its invocation prints the diagnosis FIRST and
    // its usage block last, so "last non-empty line" surfaces the boilerplate
    // and drops the only actionable line. This is the transcript that provoked
    // the issue -- `curie local up` reported "Run 'docker --help' for more
    // information" while the real cause sat four lines above it.
    #[test]
    fn failure_reason_skips_a_trailing_usage_block() {
        let stderr = "unknown flag: --profile\n\
                      \n\
                      Usage:  docker [OPTIONS] COMMAND [ARG...]\n\
                      \n\
                      Run 'docker --help' for more information\n";
        assert_eq!(failure_reason(stderr), "unknown flag: --profile");
    }

    // The same shape without a usage block: some rejections print only the
    // diagnosis plus a bare help pointer.
    #[test]
    fn failure_reason_skips_a_bare_help_pointer() {
        let stderr = "docker: 'compos' is not a docker command.\nSee 'docker --help'\n";
        assert_eq!(
            failure_reason(stderr),
            "docker: 'compos' is not a docker command."
        );
        let kubectl = "error: unknown flag: --foo\nSee 'kubectl get --help' for usage.\n";
        assert_eq!(failure_reason(kubectl), "error: unknown flag: --foo");
        let helm = "Error: execution error at (curie/templates/worker.yaml:1:2): set a host\n\nUse --debug flag to render out invalid YAML\n";
        assert_eq!(
            failure_reason(helm),
            "Error: execution error at (curie/templates/worker.yaml:1:2): set a host"
        );
    }

    // REGRESSION GUARD, and the reason the naive inverse ("take the first
    // line") is wrong: helm prints warnings BEFORE its `Error:` line, so the
    // last line is the right answer there and must stay the right answer.
    #[test]
    fn failure_reason_keeps_the_last_line_when_a_warning_precedes_the_error() {
        let stderr = "WARNING: Kubernetes configuration file is group-readable\n\
                      Error: INSTALLATION FAILED: cannot re-use a name that is still in use\n";
        assert_eq!(
            failure_reason(stderr),
            "Error: INSTALLATION FAILED: cannot re-use a name that is still in use"
        );
    }

    // The unchanged base cases: one line is that line, nothing is the default.
    #[test]
    fn failure_reason_is_unchanged_for_single_line_and_empty_stderr() {
        assert_eq!(
            failure_reason("Error: release: not found\n"),
            "Error: release: not found"
        );
        assert_eq!(failure_reason(""), "command failed");
        assert_eq!(failure_reason("   \n\n  \n"), "command failed");
    }

    // The safety property: stripping must never blank the reason. A stderr that
    // is ONLY a usage block has no diagnosis to recover, so the result falls
    // back to today's last-line answer rather than to an empty string.
    #[test]
    fn failure_reason_falls_back_rather_than_blanking_on_a_pure_usage_block() {
        let stderr = "Usage:  docker [OPTIONS] COMMAND [ARG...]\n\
                      \n\
                      Run 'docker --help' for more information\n";
        assert_eq!(
            failure_reason(stderr),
            "Run 'docker --help' for more information"
        );
    }

    // Both teardown steps completed: success, release present.
    #[test]
    fn teardown_result_all_removed_is_success() {
        let o = common_distinct_release();
        let res = complete_teardown(HelmOutcome::Removed, SweepOutcome::Removed, "", "", &o)
            .expect("a complete teardown is Ok");
        assert!(matches!(
            res,
            ClusterDownOutput::Down {
                release_was_absent: false
            }
        ));
    }

    // Already-absent release, sweep clean: success, release_was_absent true.
    #[test]
    fn teardown_result_absent_release_is_success_absent() {
        let o = common_distinct_release();
        let res = complete_teardown(HelmOutcome::Absent, SweepOutcome::Removed, "", "", &o)
            .expect("an already-absent release still completes");
        assert!(matches!(
            res,
            ClusterDownOutput::Down {
                release_was_absent: true
            }
        ));
    }

    // P1 + P2: both steps failed on an unreachable API server. Transient (exit 3),
    // and the label-scoped resume command rides in BOTH the human Display message
    // (P1: `main` renders Display, so a no-json operator must still see it) and the
    // fix (for `--json`).
    #[test]
    fn teardown_result_connectivity_both_failed_is_transient_with_resume_in_message_and_fix() {
        let o = common_distinct_release();
        let helm_err =
            "Kubernetes cluster unreachable: Get \"https://h:6443/version\": net/http: TLS handshake timeout";
        let sweep_err = "Kubernetes cluster unreachable: connection refused";
        let err = complete_teardown(
            HelmOutcome::Failed,
            SweepOutcome::Failed,
            helm_err,
            sweep_err,
            &o,
        )
        .expect_err("an incomplete teardown is an error");

        let (class, fix) = crate::exit::classify(&err);
        assert_eq!(class, crate::exit::ExitClass::Transient);
        assert_eq!(class.code(), 3);

        // P1: the resume command is IN the human Display message, not only the fix.
        let shown = err.to_string();
        assert!(
            shown.contains("curietech.ai/created-by=prod-release,curietech.ai/created-in=agent-ns"),
            "the human message must carry the label-scoped resume command: {shown}"
        );

        // --json path: the fix carries the same label-scoped resume command.
        let fix = fix.expect("a fail-forward teardown carries a resume command");
        assert!(
            fix.contains("curietech.ai/created-by=prod-release,curietech.ai/created-in=agent-ns"),
            "fix must carry the label-scoped resume command: {fix}"
        );
    }

    // Fail-forward win: helm failed (unreachable) but the sweep removed the
    // namespaces, so only the stale helm release record remains. Transient, the
    // message distinguishes the swept case (stable substring "swept"), and the
    // resume command is the helm-only line in both message and fix.
    #[test]
    fn teardown_result_connectivity_helm_only_failed_surfaces_swept_and_helm_resume() {
        let o = common_distinct_release();
        let helm_err = "Kubernetes cluster unreachable: net/http: TLS handshake timeout";
        let err = complete_teardown(HelmOutcome::Failed, SweepOutcome::Removed, helm_err, "", &o)
            .expect_err("a stale helm record is still an incomplete teardown");

        let (class, fix) = crate::exit::classify(&err);
        assert_eq!(class, crate::exit::ExitClass::Transient);

        let shown = err.to_string();
        // Distinguishes the swept-but-helm-stale case.
        assert!(shown.contains("swept"), "{shown}");
        // Only the helm step is outstanding, so the helm-only resume line rides in
        // the message (P1) ...
        assert!(
            shown.contains("helm uninstall prod-release -n agent-ns"),
            "the message must carry the helm-only resume line: {shown}"
        );
        // ... and must not drag in the (completed) sweep command.
        assert!(
            !shown.contains("delete namespace"),
            "a swept run must not list the sweep as outstanding: {shown}"
        );
        // ... and the fix is exactly the helm-only line for `--json`.
        let fix = fix.expect("a fail-forward teardown carries a resume command");
        assert_eq!(fix, "helm uninstall prod-release -n agent-ns");
    }

    // #768 core anti-regression: a zero-match sweep is NOT the same as an
    // actual removal. When Curie was installed into a pre-existing namespace
    // (#707 never labels it), the label-scoped sweep exits 0 with nothing
    // matched. Before #768 this was mapped to the same `SweepOutcome::Removed`
    // as a real deletion, so a failed helm uninstall paired with a zero-match
    // sweep produced the exact same "the run-created namespaces were swept"
    // message as a real removal, even though the pre-existing namespace's
    // workloads (and the failed release's compute) may still be running. This
    // test locks the fix: `SweepOutcome::NoMatch` must NEVER be worded as
    // "swept", and the message must say plainly that no compute was stopped.
    #[test]
    fn teardown_result_zero_match_sweep_never_claims_compute_was_removed() {
        let o = common_distinct_release();
        let helm_err = "Kubernetes cluster unreachable: net/http: TLS handshake timeout";
        let err = complete_teardown(HelmOutcome::Failed, SweepOutcome::NoMatch, helm_err, "", &o)
            .expect_err("a stale helm record is still an incomplete teardown");

        let shown = err.to_string();
        // The core anti-regression: must NOT claim the run-created namespaces
        // were swept, since nothing actually matched the selector.
        assert!(
            !shown.contains("were swept"),
            "a zero-match sweep must never be worded as an actual removal: {shown}"
        );
        // Must plainly say no compute was stopped, so an operator does not
        // mistakenly believe the failed release's workloads are gone.
        assert!(
            shown.to_lowercase().contains("no compute was stopped")
                || shown.to_lowercase().contains("no run-created namespaces matched"),
            "the message must not imply compute was removed when the sweep matched nothing: {shown}"
        );
        // The sweep itself is done (nothing to sweep), so only the helm step is
        // outstanding -- the resume command is the helm-only line, exactly like
        // the real-removal ("swept") case, in both the message and the fix.
        assert!(
            shown.contains("helm uninstall prod-release -n agent-ns"),
            "the message must carry the helm-only resume line: {shown}"
        );
        assert!(
            !shown.contains("delete namespace"),
            "a zero-match sweep has nothing outstanding, so the sweep must not be listed as a resume step: {shown}"
        );
        let (_, fix) = crate::exit::classify(&err);
        let fix = fix.expect("a fail-forward teardown carries a resume command");
        assert_eq!(fix, "helm uninstall prod-release -n agent-ns");
    }

    // #768: a zero-match sweep still counts as a COMPLETED step when helm itself
    // succeeds -- the pre-existing namespace was correctly left untouched (#707),
    // so `cluster down` overall succeeds exactly as it would if the release had
    // created and then swept its own namespace.
    #[test]
    fn teardown_result_zero_match_sweep_with_helm_removed_is_still_success() {
        let o = common_distinct_release();
        let res = complete_teardown(HelmOutcome::Removed, SweepOutcome::NoMatch, "", "", &o)
            .expect("a zero-match sweep alongside a clean helm uninstall is a complete teardown");
        assert!(matches!(
            res,
            ClusterDownOutput::Down {
                release_was_absent: false
            }
        ));
    }

    // P2: permanent failures (RBAC, authz) are NOT retryable. Both steps failed
    // with a forbidden error, so the class is a plain Failure (exit 1), NOT a
    // transient, while still failing forward: the resume command rides in message
    // and fix.
    #[test]
    fn teardown_result_permanent_failure_is_plain_failure_not_transient() {
        let o = common_distinct_release();
        let forbidden =
            "Error: query: failed to query with labels: namespaces is forbidden: User cannot list resource \"namespaces\"";
        let err = complete_teardown(
            HelmOutcome::Failed,
            SweepOutcome::Failed,
            forbidden,
            forbidden,
            &o,
        )
        .expect_err("an incomplete teardown is an error");

        let (class, fix) = crate::exit::classify(&err);
        assert_eq!(
            class,
            crate::exit::ExitClass::Failure,
            "an RBAC/permanent failure must classify as Failure, not Transient"
        );
        assert_eq!(class.code(), 1);
        assert_ne!(class, crate::exit::ExitClass::Transient);

        // Fail-forward still surfaces the resume command in message and fix.
        let shown = err.to_string();
        assert!(
            shown.contains("curietech.ai/created-by=prod-release,curietech.ai/created-in=agent-ns"),
            "even a permanent failure surfaces the label-scoped resume command: {shown}"
        );
        // Codex P2: the permanent-failure message must surface the underlying
        // reason drawn from the failed step's stderr, not a generic line that
        // drops it to --debug plumbing. The operator must see WHY teardown failed.
        assert!(
            shown.contains("forbidden"),
            "the permanent-failure message must surface the underlying stderr reason: {shown}"
        );
        let fix = fix.expect("a fail-forward teardown carries a resume command");
        assert!(
            fix.contains("curietech.ai/created-by=prod-release,curietech.ai/created-in=agent-ns"),
            "{fix}"
        );
    }

    // Codex P2: in a MIXED failure the surfaced reason must be the failure that
    // DETERMINES the exit class (the permanent, actionable problem the operator
    // must fix), not merely the first failed step. Here helm fails transiently
    // (connectivity) but the sweep then fails permanently (RBAC): the permanent
    // sweep failure blocks retry, so the class is Failure (exit 1), and the
    // message must name the permanent sweep reason (`forbidden`), not hide it
    // behind the transient helm connectivity reason.
    #[test]
    fn teardown_result_mixed_failure_surfaces_the_determining_permanent_reason() {
        let o = common_distinct_release();
        let helm_err =
            "Error: Kubernetes cluster unreachable: Get \"https://h:6443/version\": dial tcp 10.0.0.1:6443: connect: connection refused";
        let sweep_err =
            "Error: namespaces is forbidden: User \"sa\" cannot delete resource \"namespaces\" in API group";
        let err = complete_teardown(
            HelmOutcome::Failed,
            SweepOutcome::Failed,
            helm_err,
            sweep_err,
            &o,
        )
        .expect_err("an incomplete teardown is an error");

        let (class, _fix) = crate::exit::classify(&err);
        // The permanent sweep failure blocks retry: Failure (exit 1), not Transient.
        assert_eq!(
            class,
            crate::exit::ExitClass::Failure,
            "the permanent sweep failure must classify as Failure, not Transient"
        );
        assert_eq!(class.code(), 1);
        assert_ne!(class, crate::exit::ExitClass::Transient);

        // The message must surface the DETERMINING permanent reason (`forbidden`),
        // not just the transient helm connectivity reason. It is acceptable if the
        // message also includes the helm reason, but `forbidden` must be present.
        let shown = err.to_string();
        assert!(
            shown.contains("forbidden"),
            "the determining permanent sweep reason must be surfaced: {shown}"
        );
    }

    // #1251: `is_usage_header` slices `line[..6]` guarded only by a BYTE length
    // check, but the char-boundary requirement is not a byte count -- a
    // diagnosis line where the 7th byte lands inside a multi-byte character
    // panics with "byte index 6 is not a char boundary" instead of returning a
    // reason. Reverting the fix turns this RED.
    #[test]
    fn failure_reason_does_not_panic_on_multibyte_diagnosis_line() {
        let stderr = "abcdeé: dépôt manquant\n";
        assert_eq!(failure_reason(stderr), "abcdeé: dépôt manquant");
    }

    // #1251, the exact production path: `run_capture` decodes subprocess
    // stderr with `String::from_utf8_lossy`, so an invalid byte from a real
    // CLI becomes a U+FFFD replacement character (3 bytes) rather than a
    // valid multi-byte character typed by hand. Built via the same lossy
    // conversion so the test documents the real path instead of hardcoding
    // the glyph. Reverting the fix turns this RED (this is the transcript
    // from the issue: `printf "abcde\xe9fghij\n"` on a fake docker stderr).
    #[test]
    fn failure_reason_does_not_panic_on_lossy_replacement_character() {
        let stderr = String::from_utf8_lossy(b"abcde\xe9fghij\n").into_owned();
        let expected = stderr.trim().to_string();
        assert_eq!(failure_reason(&stderr), expected);
    }

    // Guard that the fix does not also break detection: a genuine `Usage:`
    // header, followed by multi-byte content the header wraps, must still be
    // recognized and cut so the diagnosis above it is what gets returned.
    #[test]
    fn failure_reason_still_cuts_a_multibyte_usage_header() {
        let stderr = "erreur: dépôt manquant\n\
                      Usage: café [OPTIONS] COMMAND\n\
                      Run 'café --help' for more information\n";
        assert_eq!(failure_reason(stderr), "erreur: dépôt manquant");
    }

    // Guard that the fix does not also break detection: a line shorter than
    // six bytes is excluded by the length check outright, and a line that is
    // exactly six bytes but is not the `usage:` prefix must not be
    // misclassified as a usage header either. The candidate line sits above a
    // real diagnosis line so a misclassification is observable through the
    // cut: an always-true predicate would treat the candidate as the usage
    // header, truncate the diagnosis after it, and return the candidate line
    // instead of the diagnosis.
    #[test]
    fn failure_reason_does_not_misclassify_short_or_nonmatching_multibyte_lines() {
        // "café!" is exactly six bytes but is not the usage prefix, so it must not
        // truncate the diagnosis that follows it.
        assert_eq!(
            failure_reason("café!\nerreur: dépôt manquant\n"),
            "erreur: dépôt manquant"
        );
        assert_eq!(
            failure_reason("café\nerreur: dépôt manquant\n"),
            "erreur: dépôt manquant"
        );
    }

    // #1251, same defect class via `teardown_result`: `helm_err`/`sweep_err`
    // come from `run_capture`'s lossy stderr too, so a failed helm step whose
    // stderr trips the same byte-boundary case must return a result carrying
    // a reason rather than panicking through `teardown_result` ->
    // `failure_reason`. Reverting the fix turns this RED.
    #[test]
    fn teardown_result_helm_failure_with_multibyte_stderr_does_not_panic() {
        let o = common_distinct_release();
        let helm_err = String::from_utf8_lossy(b"abcde\xe9fghij\n").into_owned();
        let err = complete_teardown(
            HelmOutcome::Failed,
            SweepOutcome::Removed,
            &helm_err,
            "",
            &o,
        )
        .expect_err("a failed helm step is an incomplete teardown");
        let shown = err.to_string();
        assert!(
            shown.contains(helm_err.trim()),
            "the message must surface the helm stderr reason: {shown}"
        );
    }

    #[test]
    fn status_lists_the_readonly_commands() {
        let cmds = status_commands(&common(), &fullname());
        let lines: Vec<String> = cmds.iter().map(OpsCommand::display).collect();
        assert_eq!(lines[0], "helm status curie -n curie");
        assert_eq!(lines[1], "kubectl get pods -n curie -o json");
        assert_eq!(lines[2], "kubectl get svc curie-ui -n curie -o json");
        assert_eq!(
            lines[3],
            "kubectl get svc curie-langfuse-web -n curie -o json"
        );
        assert!(
            lines[4].starts_with("kubectl config view --minify -o "),
            "{}",
            lines[4]
        );
    }

    #[test]
    fn host_from_server_url_strips_scheme_and_port() {
        assert_eq!(
            host_from_server_url("https://10.1.2.3:6443").as_deref(),
            Some("10.1.2.3")
        );
        assert_eq!(
            host_from_server_url("https://k3s.local:6443").as_deref(),
            Some("k3s.local")
        );
        assert_eq!(
            host_from_server_url("https://host").as_deref(),
            Some("host")
        );
        assert_eq!(host_from_server_url(""), None);
    }

    #[test]
    fn host_from_server_url_parses_bracketed_ipv6() {
        assert_eq!(
            host_from_server_url("https://[::1]:6443").as_deref(),
            Some("::1")
        );
        assert_eq!(
            host_from_server_url("https://[2001:db8::1]:8443").as_deref(),
            Some("2001:db8::1")
        );
        assert_eq!(
            host_from_server_url("https://[::1]").as_deref(),
            Some("::1")
        );
    }

    #[test]
    fn parse_service_reads_type_and_ports() {
        let json = r#"{"spec":{"type":"NodePort","ports":[{"port":80,"nodePort":31234}]}}"#;
        assert_eq!(
            parse_service(json),
            Some(("NodePort".into(), Some(31234), 80))
        );
        let cluster = r#"{"spec":{"type":"ClusterIP","ports":[{"port":3000}]}}"#;
        assert_eq!(
            parse_service(cluster),
            Some(("ClusterIP".into(), None, 3000))
        );
    }

    #[test]
    fn node_internal_ip_finds_first_internal_address() {
        let json = r#"{"items":[{"status":{"addresses":[
            {"type":"Hostname","address":"node1"},
            {"type":"InternalIP","address":"192.168.1.5"}
        ]}}]}"#;
        assert_eq!(node_internal_ip(json).as_deref(), Some("192.168.1.5"));
    }

    #[test]
    fn pod_summary_does_not_panic_on_empty() {
        // No items: empty items array.
        let items: Vec<serde_json::Value> = Vec::new();
        let (rows, ready, total, unhealthy, warnings) = collect_pod_summary(&items);
        assert!(rows.is_empty());
        assert_eq!((ready, total), (0, 0));
        assert!(unhealthy.is_empty());
        assert!(warnings.is_empty());
    }

    #[test]
    fn pod_summary_excludes_completed_and_terminating() {
        let json = r#"[
            {"metadata":{"name":"api0"},"status":{"phase":"Running","containerStatuses":[{"ready":true,"restartCount":0}]}},
            {"metadata":{"name":"api1"},"status":{"phase":"Running","containerStatuses":[{"ready":true,"restartCount":0}]}},
            {"metadata":{"name":"worker0"},"status":{"phase":"Running","containerStatuses":[{"ready":true,"restartCount":0}]}},
            {"metadata":{"name":"worker1"},"status":{"phase":"Running","containerStatuses":[{"ready":true,"restartCount":0}]}},
            {"metadata":{"name":"dispatcher0"},"status":{"phase":"Running","containerStatuses":[{"ready":true,"restartCount":0}]}},
            {"metadata":{"name":"ui0"},"status":{"phase":"Running","containerStatuses":[{"ready":true,"restartCount":0}]}},
            {"metadata":{"name":"postgres0"},"status":{"phase":"Running","containerStatuses":[{"ready":true,"restartCount":0}]}},
            {"metadata":{"name":"valkey0"},"status":{"phase":"Running","containerStatuses":[{"ready":true,"restartCount":0}]}},
            {"metadata":{"name":"langfuse0"},"status":{"phase":"Running","containerStatuses":[{"ready":true,"restartCount":0}]}},
            {"metadata":{"name":"otel0"},"status":{"phase":"Running","containerStatuses":[{"ready":true,"restartCount":0}]}},
            {"metadata":{"name":"runnerold","deletionTimestamp":"2024-01-01T00:00:00Z"},"status":{"phase":"Running","containerStatuses":[{"ready":true,"restartCount":0}]}},
            {"metadata":{"name":"preflight0"},"status":{"phase":"Succeeded","reason":"Completed","containerStatuses":[{"ready":false,"restartCount":0}]}},
            {"metadata":{"name":"preflight1"},"status":{"phase":"Succeeded","reason":"Completed","containerStatuses":[{"ready":false,"restartCount":0}]}},
            {"metadata":{"name":"job0"},"status":{"phase":"Succeeded","containerStatuses":[{"ready":false,"restartCount":0}]}}
        ]"#;

        let items: Vec<serde_json::Value> = serde_json::from_str(json).unwrap();
        let (_, ready, total, unhealthy, _) = collect_pod_summary(&items);
        assert_eq!((ready, total, unhealthy), (10, 10, vec![]));
    }

    #[test]
    fn pod_summary_lists_but_does_not_tally_evicted_failed_pods() {
        // Node-pressure eviction leaves a Failed pod with reason Evicted:
        // https://kubernetes.io/docs/concepts/scheduling-eviction/node-pressure-eviction/
        let json = r#"[
            {"metadata":{"name":"api0"},"status":{"phase":"Running","containerStatuses":[{"ready":true,"restartCount":0}]}},
            {"metadata":{"name":"langfuse-evicted"},"status":{"phase":"Failed","reason":"Evicted","containerStatuses":[{"ready":false,"restartCount":0}]}},
            {"metadata":{"name":"langfuse-evicted-deleting","deletionTimestamp":"2026-10-12T14:56:00Z"},"status":{"phase":"Failed","reason":"Evicted","containerStatuses":[{"ready":false,"restartCount":0}]}}
        ]"#;

        let items: Vec<serde_json::Value> = serde_json::from_str(json).unwrap();
        let (rows, ready, total, unhealthy, _) = collect_pod_summary(&items);
        assert_eq!((ready, total, unhealthy), (1, 1, vec![]));
        let listed: Vec<(&str, &str)> = rows
            .iter()
            .map(|row| (row.name.as_str(), row.status.as_str()))
            .collect();
        assert_eq!(
            listed,
            vec![
                ("api0", "Running"),
                ("langfuse-evicted", "Evicted"),
                ("langfuse-evicted-deleting", "Terminating"),
            ]
        );
    }

    #[test]
    fn pod_summary_flags_genuinely_unhealthy_steady_state_pod() {
        let json = r#"[
            {"metadata":{"name":"api0"},"status":{"phase":"Running","containerStatuses":[{"ready":true,"restartCount":0}]}},
            {"metadata":{"name":"worker0"},"status":{"phase":"Running","containerStatuses":[{"ready":true,"restartCount":0}]}},
            {"metadata":{"name":"dispatcher0"},"status":{"phase":"Pending","containerStatuses":[]}}
        ]"#;

        let items: Vec<serde_json::Value> = serde_json::from_str(json).unwrap();
        let (_, ready, total, unhealthy, _) = collect_pod_summary(&items);
        assert_eq!(
            (ready, total, unhealthy),
            (2, 3, vec!["dispatcher0".to_string()])
        );
    }

    /// #4750: a starting factory sandbox stays visible and does not fail the release.
    #[test]
    fn starting_sandbox_is_not_release_failure() {
        let release = r#"[{"metadata":{"name":"api0"},"status":{"phase":"Running","containerStatuses":[{"ready":true}]}}]"#;
        let with_sandbox = r#"[
            {"metadata":{"name":"api0"},"status":{"phase":"Running","containerStatuses":[{"ready":true}]}},
            {"metadata":{"name":"curie-thread-example"},"status":{"phase":"Pending"}}
        ]"#;
        let release_items: Vec<serde_json::Value> = serde_json::from_str(release).unwrap();
        let sandbox_items: Vec<serde_json::Value> = serde_json::from_str(with_sandbox).unwrap();
        let (_, base_ready, base_total, base_unhealthy, _) = collect_pod_summary(&release_items);
        let (rows, ready, total, unhealthy, warnings) = collect_pod_summary(&sandbox_items);
        assert!(
            rows.iter().any(|row| row.name == "curie-thread-example"),
            "the sandbox stays in the status table"
        );
        assert_eq!(
            (ready, total, &unhealthy),
            (base_ready, base_total, &base_unhealthy),
            "a starting sandbox does not change ready, total, or the convergence list"
        );
        assert_eq!(
            warnings,
            vec![
                "curie-thread-example is a runtime sandbox that is not ready (phase Pending)"
                    .to_string()
            ]
        );
        assert_eq!(
            release_healthy(rows, ready, total, unhealthy, warnings),
            serde_json::json!(true),
            "a release whose only not-ready pod is a Pending curie-thread- sandbox is healthy"
        );

        let stuck = r#"[
            {"metadata":{"name":"api0"},"status":{"phase":"Running","containerStatuses":[{"ready":true}]}},
            {"metadata":{"name":"curie-thread-stuck"},"status":{"phase":"Pending","initContainerStatuses":[{"name":"install","ready":false,"state":{"waiting":{"reason":"ImagePullBackOff"}}}],"containerStatuses":[{"name":"sandbox","ready":false,"state":{"waiting":{"reason":"PodInitializing"}}}]}}
        ]"#;
        let stuck_items: Vec<serde_json::Value> = serde_json::from_str(stuck).unwrap();
        let (_, ready, total, unhealthy, warnings) = collect_pod_summary(&stuck_items);
        assert_eq!(
            (ready, total, &unhealthy),
            (base_ready, base_total, &base_unhealthy),
            "a sandbox that cannot start stays out of ready, total, and the convergence list"
        );
        assert_eq!(
            warnings,
            vec!["curie-thread-stuck is a runtime sandbox that is not ready (phase Pending, waiting ImagePullBackOff)".to_string()]
        );

        let crash = r#"[
            {"metadata":{"name":"api0"},"status":{"phase":"Running","containerStatuses":[{"ready":true}]}},
            {"metadata":{"name":"curie-thread-crash"},"status":{"phase":"Running","containerStatuses":[{"name":"sandbox","ready":false,"state":{"waiting":{"reason":"CrashLoopBackOff"}}}]}}
        ]"#;
        let crash_items: Vec<serde_json::Value> = serde_json::from_str(crash).unwrap();
        let (_, ready, total, unhealthy, warnings) = collect_pod_summary(&crash_items);
        assert_eq!(
            (ready, total, &unhealthy),
            (base_ready, base_total, &base_unhealthy)
        );
        assert_eq!(
            warnings,
            vec!["curie-thread-crash is a runtime sandbox that is not ready (phase Running, waiting CrashLoopBackOff)".to_string()]
        );

        let running_sandbox = r#"[
            {"metadata":{"name":"api0"},"status":{"phase":"Running","containerStatuses":[{"ready":true}]}},
            {"metadata":{"name":"curie-thread-ready"},"status":{"phase":"Running","containerStatuses":[{"ready":true}]}}
        ]"#;
        let running_items: Vec<serde_json::Value> = serde_json::from_str(running_sandbox).unwrap();
        let (_, ready, total, unhealthy, warnings) = collect_pod_summary(&running_items);
        assert_eq!(
            (ready, total, &unhealthy),
            (base_ready, base_total, &base_unhealthy)
        );
        assert!(
            !warnings
                .iter()
                .any(|warning| warning.contains("curie-thread-ready")),
            "a ready sandbox is not warned as not ready: {warnings:?}"
        );

        let pending_release = r#"[
            {"metadata":{"name":"api0"},"status":{"phase":"Running","containerStatuses":[{"ready":true}]}},
            {"metadata":{"name":"dispatcher0"},"status":{"phase":"Pending"}}
        ]"#;
        let items: Vec<serde_json::Value> = serde_json::from_str(pending_release).unwrap();
        let (rows, ready, total, unhealthy, warnings) = collect_pod_summary(&items);
        assert_eq!((ready, total), (1, 2));
        assert_eq!(unhealthy, vec!["dispatcher0".to_string()]);
        let fix = status_convergence_fix(&unhealthy);
        assert!(
            fix.contains("inspect the unhealthy rollout reasons"),
            "{fix}"
        );
        assert!(fix.contains("curie cluster up"), "{fix}");
        assert_eq!(
            release_healthy(rows, ready, total, unhealthy, warnings),
            serde_json::json!(false),
            "a Pending release pod leaves healthy false"
        );
    }

    /// Healthy is the value `status` reads at `ClusterStatusOutput::to_json`.
    /// Delivery is not degraded, so the result is the tally alone.
    fn release_healthy(
        pods: Vec<PodRow>,
        ready: usize,
        total: usize,
        unhealthy: Vec<String>,
        warnings: Vec<String>,
    ) -> serde_json::Value {
        let output = ClusterStatusOutput::Status(Box::new(ClusterStatus {
            namespace: "acme".to_string(),
            revision: "1".to_string(),
            release_state: "deployed".to_string(),
            release_found: true,
            release_missing_note: None,
            pods,
            ready,
            total,
            unhealthy,
            warnings,
            pods_listed: true,
            urls: Vec::new(),
            delivery: crate::completion_outbox::Report {
                count: 0,
                oldest_age_s: 0.0,
                inflight: 0,
                retry: 0,
                terminal: 0,
                state: crate::completion_outbox::State::Empty,
                degraded: false,
                detail: String::new(),
            },
            upgrade: crate::ops::upgrade::UpgradeStatusView::idle(None),
            credentials: Vec::new(),
            factory_model_auth_mode: None,
        }));
        crate::ui::CliOutput::to_json(&output)["healthy"].clone()
    }

    /// #4750: a rejected static token is repaired by the Secret merge patch.
    #[test]
    fn authentication_rejected_fix_is_the_token_patch() {
        let reasons =
            vec!["credential tracker example (static_token): authentication rejected".to_string()];
        let fix = status_convergence_fix(&reasons);
        assert!(
            fix.contains("docs/guides/dark-factory-quickstart.md#replace-a-static-token"),
            "{fix}"
        );
        assert!(fix.contains("curie cluster status"), "{fix}");
        assert!(!fix.contains("curie cluster up"), "{fix}");

        let rollout = status_convergence_fix(&["dispatcher0".to_string()]);
        assert!(
            rollout.contains("inspect the unhealthy rollout reasons"),
            "{rollout}"
        );
        assert!(rollout.contains("curie cluster up"), "{rollout}");
        assert!(!rollout.contains("replace-a-static-token"), "{rollout}");

        let both = status_convergence_fix(&[
            "credential tracker example (static_token): authentication rejected".to_string(),
            "dispatcher0".to_string(),
        ]);
        let token_at = both.find("replace-a-static-token").expect(&both);
        let rollout_at = both.find("curie cluster up").expect(&both);
        assert!(token_at < rollout_at, "{both}");
        assert!(
            both.contains("`curie cluster status`; inspect the unhealthy rollout reasons"),
            "{both}"
        );
    }

    #[test]
    fn node_http_url_brackets_ipv6_and_appends_path() {
        assert_eq!(
            node_http_url("10.0.0.5", 31234, "/api"),
            "http://10.0.0.5:31234/api"
        );
        assert_eq!(
            node_http_url("::1", 31234, "/api"),
            "http://[::1]:31234/api"
        );
        assert_eq!(
            node_http_url("node.local", 30080, "/?api=1"),
            "http://node.local:30080/?api=1"
        );
        assert_eq!(
            node_http_url("10.0.0.5", 30080, ""),
            "http://10.0.0.5:30080"
        );
    }

    // ---- resolve_api_endpoint (#1130): the one UI-then-API Service resolver
    // behind both `discover_api_url` and the observability API row.

    /// The api Service as `api.service.type=NodePort` renders it.
    const API_NODEPORT_SVC: &str =
        r#"{"spec":{"type":"NodePort","ports":[{"port":8000,"nodePort":30799}]}}"#;
    const API_CLUSTERIP_SVC: &str = r#"{"spec":{"type":"ClusterIP","ports":[{"port":8000}]}}"#;
    const UNASSIGNED_NODEPORT_SVC: &str = r#"{"spec":{"type":"NodePort","ports":[{"port":80}]}}"#;

    fn discovered(endpoint: ApiEndpoint) -> Result<String> {
        discovered_api_url(endpoint, &common(), &fullname())
    }

    #[test]
    fn ui_nodeport_resolves_to_the_ui_api_proxy_ahead_of_the_api_nodeport() {
        assert_eq!(
            resolve_api_endpoint(Some(NODEPORT_SVC), Some(API_NODEPORT_SVC), Some("10.0.0.5")),
            ApiEndpoint::UiProxy("http://10.0.0.5:31234/api".to_string())
        );
        assert_eq!(
            resolve_api_endpoint(Some(NODEPORT_SVC), None, Some("::1")),
            ApiEndpoint::UiProxy("http://[::1]:31234/api".to_string()),
            "an IPv6 node host is bracketed"
        );
    }

    #[test]
    fn ui_clusterip_plus_api_nodeport_resolves_to_the_api_nodeport() {
        // No /api suffix: that path is the UI's proxy, not the API itself.
        assert_eq!(
            resolve_api_endpoint(
                Some(CLUSTERIP_SVC),
                Some(API_NODEPORT_SVC),
                Some("10.0.0.5")
            ),
            ApiEndpoint::ApiNodePort("http://10.0.0.5:30799".to_string())
        );
        assert_eq!(
            discovered(resolve_api_endpoint(
                Some(CLUSTERIP_SVC),
                Some(API_NODEPORT_SVC),
                Some("10.0.0.5"),
            ))
            .unwrap(),
            "http://10.0.0.5:30799"
        );
    }

    #[test]
    fn every_unusable_ui_service_falls_back_to_the_api_nodeport() {
        for ui in [
            None,
            Some(CLUSTERIP_SVC),
            Some(UNASSIGNED_NODEPORT_SVC),
            Some(""),
        ] {
            assert_eq!(
                resolve_api_endpoint(ui, Some(API_NODEPORT_SVC), Some("10.0.0.5")),
                ApiEndpoint::ApiNodePort("http://10.0.0.5:30799".to_string()),
                "ui service {ui:?}"
            );
        }
    }

    #[test]
    fn no_nodeport_route_names_the_ui_services_state() {
        for (ui, api, host, expected) in [
            (
                Some(CLUSTERIP_SVC),
                Some(API_CLUSTERIP_SVC),
                Some("10.0.0.5"),
                ApiUnreachable::UiNotExposed,
            ),
            (
                Some(UNASSIGNED_NODEPORT_SVC),
                Some(API_CLUSTERIP_SVC),
                Some("10.0.0.5"),
                ApiUnreachable::UiNodePortUnassigned,
            ),
            (
                Some(""),
                None,
                Some("10.0.0.5"),
                ApiUnreachable::UiUnreadable,
            ),
            (
                None,
                Some(API_CLUSTERIP_SVC),
                Some("10.0.0.5"),
                ApiUnreachable::UiAbsent,
            ),
            (
                Some(NODEPORT_SVC),
                Some(API_NODEPORT_SVC),
                None,
                ApiUnreachable::NoHost,
            ),
            (None, Some(API_NODEPORT_SVC), None, ApiUnreachable::NoHost),
        ] {
            assert_eq!(
                resolve_api_endpoint(ui, api, host),
                ApiEndpoint::PortForward(expected),
                "ui {ui:?}, api {api:?}, host {host:?}"
            );
        }
        assert_eq!(
            resolve_api_endpoint(None, None, Some("10.0.0.5")),
            ApiEndpoint::Unreadable
        );
    }

    #[test]
    fn discovered_api_url_errors_keep_the_deploy_vocabulary() {
        for (endpoint, wanted) in [
            (
                ApiEndpoint::PortForward(ApiUnreachable::NoHost),
                "node host",
            ),
            (
                ApiEndpoint::PortForward(ApiUnreachable::UiNodePortUnassigned),
                "not been assigned a nodePort",
            ),
            (
                ApiEndpoint::PortForward(ApiUnreachable::UiNotExposed),
                "--no-expose",
            ),
            (
                ApiEndpoint::PortForward(ApiUnreachable::UiUnreadable),
                "could not read the UI service",
            ),
            (
                ApiEndpoint::PortForward(ApiUnreachable::UiAbsent),
                "ui.deploy=false",
            ),
            (
                ApiEndpoint::Unreadable,
                "could not read the curie-ui or curie-api service",
            ),
        ] {
            let error = discovered(endpoint.clone())
                .expect_err("no NodePort route is an error")
                .to_string();
            assert!(error.contains(wanted), "{endpoint:?}: {error}");
            assert!(error.contains("--api-url"), "{endpoint:?}: {error}");
        }
        // Once the UI is ruled out, the error must say the api Service was
        // tried too, and name the port-forward that does reach it.
        for reason in [
            ApiUnreachable::UiNotExposed,
            ApiUnreachable::UiNodePortUnassigned,
            ApiUnreachable::UiAbsent,
        ] {
            let error = discovered(ApiEndpoint::PortForward(reason))
                .unwrap_err()
                .to_string();
            assert!(
                error.contains("curie-api is not NodePort-exposed")
                    && error.contains("kubectl port-forward svc/curie-api 8000:8000"),
                "{reason:?}: {error}"
            );
        }
    }

    #[test]
    fn resolve_service_endpoint_nodeport_builds_the_node_url() {
        // api=true appends the Console's `/?api=1` suffix path.
        assert_eq!(
            resolve_service_endpoint(NODEPORT_SVC, "10.0.0.5", true),
            ServiceEndpoint::NodePortUrl("http://10.0.0.5:31234/?api=1".to_string())
        );
        // api=false yields the bare node URL -- no `?api=1`.
        assert_eq!(
            resolve_service_endpoint(NODEPORT_SVC, "10.0.0.5", false),
            ServiceEndpoint::NodePortUrl("http://10.0.0.5:31234".to_string())
        );
        // An IPv6 host is bracketed so the authority stays valid (via node_http_url).
        assert_eq!(
            resolve_service_endpoint(NODEPORT_SVC, "::1", true),
            ServiceEndpoint::NodePortUrl("http://[::1]:31234/?api=1".to_string())
        );
    }

    #[test]
    fn resolve_service_endpoint_clusterip_yields_a_port_forward_hint() {
        // ClusterIP: not node-exposed, so the caller must port-forward. Each
        // privileged service port maps to a deterministic non-privileged local port.
        let http_clusterip = r#"{"spec":{"type":"ClusterIP","ports":[{"port":80}]}}"#;
        let http_endpoint = resolve_service_endpoint(http_clusterip, "10.0.0.5", true);
        let ServiceEndpoint::PortForwardHint {
            local: http_local,
            port: http_port,
        } = http_endpoint
        else {
            panic!("ClusterIP services must yield a port-forward hint");
        };
        assert_eq!(http_local, 18080);
        assert_eq!(http_port, 80);
        assert!(
            http_local >= 1024,
            "the local port must be bindable by a non-root user"
        );

        let https_clusterip = r#"{"spec":{"type":"ClusterIP","ports":[{"port":443}]}}"#;
        let https_endpoint = resolve_service_endpoint(https_clusterip, "10.0.0.5", true);
        let ServiceEndpoint::PortForwardHint {
            local: https_local,
            port: https_port,
        } = https_endpoint
        else {
            panic!("ClusterIP services must yield a port-forward hint");
        };
        assert_eq!(https_local, 18443);
        assert_eq!(https_port, 443);
        assert!(
            https_local >= 1024,
            "the local port must be bindable by a non-root user"
        );

        // An absent port parses as 0, which falls back to local port 8080.
        let no_port = r#"{"spec":{"type":"ClusterIP","ports":[{}]}}"#;
        assert_eq!(
            resolve_service_endpoint(no_port, "10.0.0.5", true),
            ServiceEndpoint::PortForwardHint {
                local: 8080,
                port: 0
            }
        );
    }

    #[test]
    fn resolve_service_endpoint_boundary_variants_do_not_panic() {
        // NodePort type but the nodePort is not assigned yet (release settling).
        let unassigned = r#"{"spec":{"type":"NodePort","ports":[{"port":80}]}}"#;
        assert_eq!(
            resolve_service_endpoint(unassigned, "10.0.0.5", true),
            ServiceEndpoint::UnassignedNodePort
        );
        // Malformed / empty JSON is unreadable, never a panic.
        assert_eq!(
            resolve_service_endpoint("", "10.0.0.5", true),
            ServiceEndpoint::Unreadable
        );
        assert_eq!(
            resolve_service_endpoint("{not json", "10.0.0.5", true),
            ServiceEndpoint::Unreadable
        );
        // Well-formed JSON with no spec is also unreadable.
        assert_eq!(
            resolve_service_endpoint(r#"{"metadata":{"name":"ui"}}"#, "10.0.0.5", true),
            ServiceEndpoint::Unreadable
        );
    }

    #[test]
    fn port_forward_hint_reproduces_the_status_hint_text() {
        // The exact hint `cluster status` prints today for a ClusterIP service
        // (PR#34 visual-parity guard): two spaces before `then`.
        assert_eq!(
            port_forward_hint("curie", "curie-ui", 18080, 80, "/?api=1"),
            "kubectl -n curie port-forward svc/curie-ui 18080:80  then http://localhost:18080/?api=1"
        );
        // The 0-port fallback surfaces local 8080 while still forwarding to 0.
        assert_eq!(
            port_forward_hint("curie", "curie-langfuse-web", 8080, 0, ""),
            "kubectl -n curie port-forward svc/curie-langfuse-web 8080:0  then http://localhost:8080"
        );
    }

    #[test]
    fn service_url_json_uses_the_privileged_port_forward_hint() {
        let clusterip = r#"{"spec":{"type":"ClusterIP","ports":[{"port":80}]}}"#;
        let endpoint = resolve_service_endpoint(clusterip, "10.0.0.5", true);
        let ServiceEndpoint::PortForwardHint { local, port } = endpoint else {
            panic!("ClusterIP services must yield a port-forward hint");
        };
        let service_url = ServiceUrl {
            label: "UI".to_string(),
            name: "curie-ui".to_string(),
            namespace: "curie".to_string(),
            api: true,
            kind: ServiceUrlKind::PortForward { local, port },
        };

        assert_eq!(
            service_url.to_json(),
            serde_json::json!({
                "name": "UI",
                "url": null,
                "note": "kubectl -n curie port-forward svc/curie-ui 18080:80  then http://localhost:18080/?api=1",
            })
        );
    }

    #[test]
    fn service_url_port_forward_hint_preserves_a_human_identity_target() {
        let service_url = ServiceUrl {
            label: "UI".to_string(),
            name: "curie-ui".to_string(),
            namespace: "curie".to_string(),
            api: true,
            kind: ServiceUrlKind::PortForward {
                local: 18080,
                port: 80,
            },
        };
        let ui = crate::ui::Ui::resolve(
            crate::ui::ColorFlag::Never,
            false,
            false,
            false,
            &crate::ui::UiEnv {
                no_color: false,
                clicolor_zero: false,
                clicolor_force: false,
                term_dumb: false,
                ci: false,
                stderr_tty: true,
                stdout_tty: true,
                utf8: true,
                truecolor: false,
            },
        );
        let target = ui.url("http://localhost:18080/?api=1");
        assert_eq!(target, "http://localhost:18080/?api=1");
        assert_eq!(
            service_url.port_forward_hint(18080, 80, &target),
            "kubectl -n curie port-forward svc/curie-ui 18080:80  then http://localhost:18080/?api=1"
        );
    }

    #[test]
    fn api_base_endpoint_maps_ui_service_to_a_non_browsable_api_endpoint() {
        // A NodePort ui service resolves to the UI /api proxy URL (#360) and is
        // NEVER browsable -- it is an agent target, not a webapp.
        let ep = api_base_endpoint(
            &common(),
            &fullname(),
            Some(NODEPORT_SVC),
            None,
            Some("10.0.0.5"),
        );
        assert_eq!(ep.name, "Curie API");
        assert_eq!(ep.url.as_deref(), Some("http://10.0.0.5:31234/api"));
        assert_eq!(ep.note, None);
        assert!(!ep.browsable);
    }

    #[test]
    fn api_base_endpoint_degrades_to_a_note_when_the_ui_service_is_unreadable() {
        // Unreadable ui service: degrade to a note endpoint rather than failing
        // the whole command, and never smuggle the message into `url`.
        let ep = api_base_endpoint(&common(), &fullname(), Some(""), None, Some("10.0.0.5"));
        assert_eq!(ep.name, "Curie API");
        assert_eq!(ep.url, None, "a degraded endpoint must not carry a url");
        assert!(
            ep.note.is_some(),
            "a degraded endpoint must explain itself in `note`"
        );
        assert!(!ep.browsable);
    }

    #[test]
    fn api_base_endpoint_reports_a_missing_ui_service_as_not_found() {
        // Not "could not read" (the deploy-path wording): the true condition is
        // not-found, and this row must agree with the `ui` row from
        // `service_surface`.
        let ep = api_base_endpoint(&common(), &fullname(), None, None, Some("10.0.0.5"));
        assert_eq!(ep.url, None);
        assert_eq!(
            ep.note.as_deref(),
            Some("services curie-ui and curie-api not found")
        );
        assert!(!ep.browsable);
        assert_no_api_url_hint(&ep);
    }

    #[test]
    fn api_base_endpoint_hints_a_port_forward_for_a_clusterip_ui_service() {
        // `--no-expose` is a supported install mode, so this is a real path,
        // not an error: hand back an actionable port-forward for the API
        // service instead of deploy's dead --api-url hint.
        let ep = api_base_endpoint(
            &common(),
            &fullname(),
            Some(CLUSTERIP_SVC),
            None,
            Some("10.0.0.5"),
        );
        assert_eq!(ep.url, None);
        assert_eq!(
            ep.note.as_deref(),
            Some(
                "kubectl -n curie port-forward svc/curie-api 8000:8000  then http://localhost:8000"
            )
        );
        assert!(!ep.browsable);
        assert_no_api_url_hint(&ep);
    }

    #[test]
    fn api_base_endpoint_notes_stay_plain_for_the_json_payload() {
        // `Ui::emit_json` documents the payload as machine-consumed: no ANSI.
        for ep in [
            api_base_endpoint(&common(), &fullname(), None, None, Some("10.0.0.5")),
            api_base_endpoint(
                &common(),
                &fullname(),
                Some(CLUSTERIP_SVC),
                None,
                Some("10.0.0.5"),
            ),
            api_base_endpoint(&common(), &fullname(), Some(""), None, Some("10.0.0.5")),
            api_base_endpoint(&common(), &fullname(), Some(NODEPORT_SVC), None, None),
        ] {
            let note = ep.note.as_deref().unwrap_or("");
            assert!(
                !note.contains('\u{1b}'),
                "note must carry no ANSI: {note:?}"
            );
            assert_no_api_url_hint(&ep);
        }
    }

    #[test]
    fn observability_api_row_uses_api_nodeport_when_ui_absent() {
        // ui.deploy=false with api.service.type=NodePort: ordinary cluster
        // verbs reach the API, so this row must too (#1130).
        for ui in [None, Some(CLUSTERIP_SVC)] {
            let ep = api_base_endpoint(
                &common(),
                &fullname(),
                ui,
                Some(API_NODEPORT_SVC),
                Some("10.0.0.5"),
            );
            assert_eq!(ep.url.as_deref(), Some("http://10.0.0.5:30799"), "{ui:?}");
            assert_eq!(ep.note, None, "{ui:?}");
            assert!(!ep.browsable, "the API base is never browsable");
        }
    }

    #[test]
    fn observability_api_row_hints_a_port_forward_when_only_a_clusterip_api_remains() {
        let ep = api_base_endpoint(
            &common(),
            &fullname(),
            None,
            Some(API_CLUSTERIP_SVC),
            Some("10.0.0.5"),
        );
        assert_eq!(ep.url, None);
        assert_eq!(
            ep.note.as_deref(),
            Some(
                "kubectl -n curie port-forward svc/curie-api 8000:8000  then http://localhost:8000"
            )
        );
        assert_no_api_url_hint(&ep);
    }

    #[test]
    fn api_base_endpoint_hints_a_port_forward_when_the_host_is_unresolvable() {
        let ep = api_base_endpoint(&common(), &fullname(), Some(NODEPORT_SVC), None, None);
        assert_eq!(ep.url, None);
        assert_eq!(
            ep.note.as_deref(),
            Some(
                "kubectl -n curie port-forward svc/curie-api 8000:8000  then http://localhost:8000"
            )
        );
        assert!(!ep.browsable);
        assert_no_api_url_hint(&ep);
    }

    // ---- service_surface: the whole cluster-tier ServiceEndpoint -> Endpoint
    // mapper. It decides url-vs-note and owns `browsable`, the --open gate.

    #[test]
    fn service_surface_maps_a_nodeport_service_to_a_browsable_url_row() {
        let ep = service_surface(
            &common(),
            &fullname(),
            "ui",
            "Curie Console",
            Some(NODEPORT_SVC),
            Some("10.0.0.5"),
            true,
        );
        assert_eq!(ep.name, "Curie Console");
        assert_eq!(ep.url.as_deref(), Some("http://10.0.0.5:31234/?api=1"));
        assert_eq!(ep.note, None);
        assert!(ep.browsable, "a resolved NodePort URL is the --open target");
    }

    #[test]
    fn service_surface_degrades_when_the_service_is_not_found() {
        let ep = service_surface(
            &common(),
            &fullname(),
            "ui",
            "Curie Console",
            None,
            Some("10.0.0.5"),
            true,
        );
        assert_eq!(ep.url, None, "a degraded row must never carry a url");
        assert_eq!(ep.note.as_deref(), Some("service curie-ui not found"));
        assert!(!ep.browsable, "--open must not fire on a degraded row");
    }

    #[test]
    fn service_surface_degrades_when_the_node_host_is_unresolvable() {
        // Pins the deliberate divergence from `cluster status`: this twin does
        // NOT inherit `discover_host()`'s `localhost` fallback, so an
        // unresolvable host is an explicit note, never a fabricated URL.
        let ep = service_surface(
            &common(),
            &fullname(),
            "ui",
            "Curie Console",
            Some(NODEPORT_SVC),
            None,
            true,
        );
        assert_eq!(ep.url, None, "must not fabricate a localhost URL");
        assert_eq!(
            ep.note.as_deref(),
            Some("could not determine a node host to reach service curie-ui")
        );
        assert!(!ep.browsable);
    }

    #[test]
    fn service_surface_degrades_an_unassigned_nodeport_to_a_note() {
        let unassigned = r#"{"spec":{"type":"NodePort","ports":[{"port":80}]}}"#;
        let ep = service_surface(
            &common(),
            &fullname(),
            "ui",
            "Curie Console",
            Some(unassigned),
            Some("10.0.0.5"),
            true,
        );
        assert_eq!(ep.url, None);
        assert_eq!(
            ep.note.as_deref(),
            Some("service curie-ui is NodePort but exposes no nodePort yet")
        );
        assert!(!ep.browsable);
    }

    #[test]
    fn service_surface_maps_a_clusterip_service_to_a_plain_port_forward_note() {
        let ep = service_surface(
            &common(),
            &fullname(),
            "langfuse-web",
            "Langfuse UI",
            Some(CLUSTERIP_SVC),
            Some("10.0.0.5"),
            false,
        );
        assert_eq!(ep.url, None);
        let note = ep.note.as_deref().expect("a port-forward hint");
        assert_eq!(
            note,
            "kubectl -n curie port-forward svc/curie-langfuse-web 3000:3000  then http://localhost:3000"
        );
        // Serialized into the --json payload, which is machine-consumed.
        assert!(
            !note.contains('\u{1b}'),
            "note must carry no ANSI: {note:?}"
        );
        assert!(!ep.browsable, "a port-forward row is not a browser target");
    }

    #[test]
    fn service_surface_degrades_an_unreadable_service_to_a_note() {
        let ep = service_surface(
            &common(),
            &fullname(),
            "ui",
            "Curie Console",
            Some("{not json"),
            Some("10.0.0.5"),
            true,
        );
        assert_eq!(ep.url, None);
        assert_eq!(ep.note.as_deref(), Some("could not read service curie-ui"));
        assert!(!ep.browsable);
    }

    #[test]
    fn observability_dry_run_lists_the_api_service_lookup() {
        // The live path reads the api Service for the API row, so the plan
        // must show that read too (#1130).
        let lines: Vec<String> = observability_commands(&common(), &fullname())
            .iter()
            .map(|c| c.display())
            .collect();
        assert!(
            lines.contains(&"kubectl get svc curie-api -n curie -o json".to_string()),
            "{lines:?}"
        );
    }

    #[test]
    fn observability_dry_run_plan_lists_the_read_only_lookups() {
        let lines: Vec<String> = observability_commands(&common(), &fullname())
            .iter()
            .map(|c| c.display())
            .collect();
        assert_eq!(lines.len(), 5, "{lines:?}");
        assert!(
            lines.iter().any(|l| l.contains("get svc curie-ui")),
            "{lines:?}"
        );
        assert!(
            lines
                .iter()
                .any(|l| l.contains("get svc curie-langfuse-web")),
            "{lines:?}"
        );
    }

    fn model_auth_mode_status(mode: Option<String>) -> ClusterStatusOutput {
        ClusterStatusOutput::Status(Box::new(ClusterStatus {
            namespace: "acme".to_string(),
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
            delivery: crate::completion_outbox::Report::unknown(),
            upgrade: crate::ops::upgrade::UpgradeStatusView::idle(None),
            credentials: Vec::new(),
            factory_model_auth_mode: mode,
        }))
    }

    #[test]
    fn model_auth_mode_status_reads_the_computed_chart_value() {
        for mode in ["service", "personal"] {
            let computed = serde_json::json!({"factory": {"modelAuthMode": mode}});
            let read = factory_model_auth_mode(Some(&computed));
            assert_eq!(read.as_deref(), Some(mode));
            let json = crate::ui::CliOutput::to_json(&model_auth_mode_status(read.clone()));
            assert_eq!(json["factory_model_auth_mode"], mode, "{json}");
            assert_eq!(
                factory_model_auth_mode_line(read.as_deref()),
                format!("factory model auth mode: {mode}")
            );
        }
    }

    #[test]
    fn model_auth_mode_status_is_null_without_computed_values() {
        let read = factory_model_auth_mode(None);
        assert_eq!(read, None);
        let json = crate::ui::CliOutput::to_json(&model_auth_mode_status(read.clone()));
        assert!(
            json.get("factory_model_auth_mode")
                .is_some_and(serde_json::Value::is_null),
            "{json}"
        );
        assert_eq!(
            factory_model_auth_mode_line(read.as_deref()),
            "factory model auth mode: unknown (not readable from the computed release values)"
        );
    }

    /// A release upgraded with --reuse-values from a chart without the key
    /// still runs whatever its retained raw extraEnv entry says.
    #[test]
    fn model_auth_mode_status_reads_a_retained_raw_entry_without_the_key() {
        for (pointer, mode) in [
            ("api", "personal"),
            ("worker", "personal"),
            ("worker", "service"),
        ] {
            let computed = serde_json::json!({
                "factory": {"enabled": true},
                pointer: {"extraEnv": [
                    {"name": "ACME_EXTENSION", "value": "1"},
                    {"name": "FACTORY_MODEL_AUTH_MODE", "value": mode},
                ]},
            });
            let read = factory_model_auth_mode(Some(&computed));
            assert_eq!(read.as_deref(), Some(mode), "{computed}");
            let json = crate::ui::CliOutput::to_json(&model_auth_mode_status(read.clone()));
            assert_eq!(json["factory_model_auth_mode"], mode, "{json}");
            assert_eq!(
                factory_model_auth_mode_line(read.as_deref()),
                format!("factory model auth mode: {mode}")
            );
        }
    }

    /// Without the key or a raw entry, the chart template renders service.
    #[test]
    fn model_auth_mode_status_defaults_to_service_without_the_key() {
        for computed in [
            serde_json::json!({}),
            serde_json::json!({"factory": {}}),
            serde_json::json!({"api": {"extraEnv": [{"name": "ACME_EXTENSION", "value": "1"}]}}),
        ] {
            let read = factory_model_auth_mode(Some(&computed));
            assert_eq!(read.as_deref(), Some("service"), "{computed}");
            let json = crate::ui::CliOutput::to_json(&model_auth_mode_status(read.clone()));
            assert_eq!(json["factory_model_auth_mode"], "service", "{json}");
            assert_eq!(
                factory_model_auth_mode_line(read.as_deref()),
                "factory model auth mode: service"
            );
        }
    }

    /// The API reads its settings case-insensitively, so a retained entry
    /// counts under any case of the name.
    #[test]
    fn model_auth_mode_status_reads_a_case_variant_raw_entry() {
        let lower_case = serde_json::json!({
            "api": {"extraEnv": [{"name": "factory_model_auth_mode", "value": "personal"}]},
        });
        assert_eq!(
            factory_model_auth_mode(Some(&lower_case)).as_deref(),
            Some("personal")
        );
        let agree = serde_json::json!({
            "api": {"extraEnv": [{"name": "Factory_Model_Auth_Mode", "value": "personal"}]},
            "worker": {"extraEnv": [{"name": "FACTORY_MODEL_AUTH_MODE", "value": "personal"}]},
        });
        assert_eq!(
            factory_model_auth_mode(Some(&agree)).as_deref(),
            Some("personal")
        );
    }

    /// Retained API and worker literals that disagree mean no single mode runs.
    #[test]
    fn model_auth_mode_status_is_null_when_raw_entries_disagree() {
        let disagree = serde_json::json!({
            "api": {"extraEnv": [{"name": "FACTORY_MODEL_AUTH_MODE", "value": "personal"}]},
            "worker": {"extraEnv": [{"name": "FACTORY_MODEL_AUTH_MODE", "value": "service"}]},
        });
        assert_eq!(factory_model_auth_mode(Some(&disagree)), None);
        let reversed = serde_json::json!({
            "api": {"extraEnv": [{"name": "FACTORY_MODEL_AUTH_MODE", "value": "service"}]},
            "worker": {"extraEnv": [{"name": "FACTORY_MODEL_AUTH_MODE", "value": "personal"}]},
        });
        assert_eq!(factory_model_auth_mode(Some(&reversed)), None);
    }

    /// The chart value wins over a retained raw entry once both exist.
    #[test]
    fn model_auth_mode_status_prefers_the_chart_value_over_a_raw_entry() {
        let computed = serde_json::json!({
            "factory": {"modelAuthMode": "personal"},
            "worker": {"extraEnv": [{"name": "FACTORY_MODEL_AUTH_MODE", "value": "service"}]},
        });
        assert_eq!(
            factory_model_auth_mode(Some(&computed)).as_deref(),
            Some("personal")
        );
        let unreadable = serde_json::json!({
            "worker": {"extraEnv": [{"name": "FACTORY_MODEL_AUTH_MODE", "value": "Personal"}]},
        });
        assert_eq!(factory_model_auth_mode(Some(&unreadable)), None);
    }
}
