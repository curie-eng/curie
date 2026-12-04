//! Local runner orchestration via the Docker CLI.
//!
//! `curie skill up` boots the D1 runner image with the ACI-frozen boot env
//! (runner/README.md documents the recipe); `stop` tears it down. Shelling out
//! to `docker` keeps the CLI dependency-light: the target machine is a dev
//! laptop that already has Docker if it can run the runner at all.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use curie_aci_protocol::env_keys;
use tokio::process::Command;

pub fn published_host(published: Option<&str>) -> &str {
    published.unwrap_or("localhost")
}

pub fn published_endpoint(published: Option<&str>, port: u16) -> String {
    let host = published_host(published);
    if host.contains(':') && !host.starts_with('[') {
        format!("http://[{host}]:{port}")
    } else {
        format!("http://{host}:{port}")
    }
}

/// Validate the published address before creating Docker resources.
pub fn published_host_setting() -> Result<Option<String>> {
    let host = match std::env::var("DOCKER_PUBLISHED_HOST") {
        Ok(host) => host,
        Err(std::env::VarError::NotPresent) => return Ok(None),
        Err(_) => {
            return Err(crate::exit::usage(
                "DOCKER_PUBLISHED_HOST must be valid text",
            ))
        }
    };
    let url = reqwest::Url::parse(&published_endpoint(Some(&host), 8080));
    if host.is_empty()
        || host.chars().any(char::is_whitespace)
        || !url.is_ok_and(|url| {
            url.host_str().is_some()
                && url.username().is_empty()
                && url.password().is_none()
                && url.port() == Some(8080)
                && url.path() == "/"
                && url.query().is_none()
                && url.fragment().is_none()
        })
    {
        return Err(crate::exit::usage(
            "DOCKER_PUBLISHED_HOST must be a hostname or IP address without a scheme or port",
        ));
    }
    Ok(Some(host))
}

/// Everything `docker run` needs to boot a local runner container.
#[derive(Debug, Clone)]
pub struct StartSpec {
    pub image: String,
    pub container_name: String,
    pub host_port: u16,
    pub plugin_dir: PathBuf,
    pub session_id: String,
    pub sandbox_id: String,
    pub budget_json: String,
    pub fake_model: bool,
    pub network: Option<String>,
    pub otel_endpoint: Option<String>,
    pub model_base_url: Option<String>,
    /// Model id forwarded as `CURIE_MODEL`; `None` leaves the runner on its
    /// SDK default.
    pub model: Option<String>,
    /// Env vars forwarded from the caller's environment when set (model
    /// credentials for real-model runs; never baked into the args as values).
    pub passthrough_env: Vec<String>,
    /// Env values supplied only to the Docker CLI process. Used for secrets
    /// loaded from Curie private storage so they can be forwarded by `-e NAME`
    /// without mutating the Curie process env or appearing in argv.
    pub docker_env: Vec<(String, String)>,
}

/// Everything `docker run` needs for a one shot offline MCP load check.
#[derive(Debug, Clone)]
pub struct CheckSpec {
    pub image: String,
    pub plugin_dir: String,
    pub timeout_s: u64,
}

/// Container-isolation flags applied to every local runner container (#631):
/// a read-only root filesystem (+ tmpfs for `/tmp` and the non-root runner's
/// HOME so it can still write), all Linux capabilities dropped, and
/// no-new-privileges. Mirrors the K8s runner `securityContext` and the worker
/// Docker substrate's `RunnerHardening`
/// (`apps/worker/src/curie_worker/sandbox/docker.py`). Local mode accepts
/// TRUSTED bundles only and is not the Kubernetes security boundary; these are
/// practical defense-in-depth so a trusted-but-buggy bundle cannot escalate on
/// the host. Docker's default seccomp profile stays active (never unconfined).
/// Resource caps (memory/cpu) are intentionally left to the worker substrate,
/// which runs the untrusted product loop; the interactive skill-dev loop here
/// keeps them off so a developer's heavy local run is not throttled.
fn runner_hardening_args() -> Vec<String> {
    vec![
        "--read-only".into(),
        "--tmpfs".into(),
        "/tmp:rw,mode=1777".into(),
        "--tmpfs".into(),
        "/home/runner:rw,mode=1777".into(),
        "--cap-drop".into(),
        "ALL".into(),
        "--security-opt".into(),
        "no-new-privileges".into(),
    ]
}

impl CheckSpec {
    /// The one shot check container argv (after the `docker` executable).
    pub fn run_args(&self, volume: &str) -> Vec<String> {
        let mut args: Vec<String> = vec![
            "run".into(),
            "--rm".into(),
            // Offline contract: the check must never reach the network. A bundle
            // with a remote (`url:`) MCP server, or a stdio server that phones
            // home at startup, must fail (red) rather than pass by connecting
            // out. `--network none` is empirically verified NOT to break the
            // legitimate in-bundle stdio-server case.
            "--network".into(),
            "none".into(),
        ];
        // Same container isolation as the long-lived runner (#631): the check
        // executes an untrusted bundle's MCP servers, so it must not run looser.
        args.extend(runner_hardening_args());
        args.extend([
            "-v".into(),
            format!("{volume}:/plugin:ro"),
            "-e".into(),
            format!("{}=/plugin", env_keys::CURIE_PLUGIN_DIR),
            "-e".into(),
            format!("CURIE_CHECK_TIMEOUT_S={}", self.timeout_s),
        ]);
        args.extend([
            "--label".into(),
            CLI_MANAGED_LABEL.into(),
            "--label".into(),
            format!("{SNAPSHOT_VOLUME_LABEL}={volume}"),
        ]);
        args.extend([
            self.image.clone(),
            "python".into(),
            "-m".into(),
            "curie_runner.check".into(),
        ]);
        args
    }
}

/// Runner-local dev flag, read by `runner/src/curie_runner/config.py`. Not a
/// boot-env key (the ACI contract is frozen), so it is spelled here, not in
/// `env_keys`.
const RUNNER_ALLOW_TOKENLESS_ENV: &str = "CURIE_RUNNER_ALLOW_TOKENLESS";

impl StartSpec {
    /// The `docker run` argument vector (after the `docker` executable).
    pub fn run_args(&self, volume: &str) -> Vec<String> {
        let mut args: Vec<String> = vec![
            "run".into(),
            "-d".into(),
            "--name".into(),
            self.container_name.clone(),
            "-p".into(),
            format!("{}:8080", self.host_port),
            "-v".into(),
            format!("{volume}:/plugin:ro"),
            "-e".into(),
            format!("{}=/plugin", env_keys::CURIE_PLUGIN_DIR),
            "-e".into(),
            format!("{}={}", env_keys::CURIE_SESSION_ID, self.session_id),
            "-e".into(),
            format!("{}={}", env_keys::CURIE_SANDBOX_ID, self.sandbox_id),
            "-e".into(),
            format!("{}={}", env_keys::CURIE_BUDGET, self.budget_json),
            // Runner-local dev knob (#3821), not a boot-env key: the runner
            // refuses to boot without CURIE_RUNNER_TOKEN, but the skill-tier
            // runner is deliberately tokenless (the CLI dials it without a
            // bearer), so every StartSpec runner opts in. CheckSpec does not
            // serve and does not get it.
            "-e".into(),
            format!("{RUNNER_ALLOW_TOKENLESS_ENV}=1"),
        ];
        // Container isolation (#631): read-only rootfs + tmpfs, cap-drop ALL,
        // no-new-privileges. Mirrors the worker Docker substrate + K8s runner.
        args.extend(runner_hardening_args());
        // Identify CLI-booted runners (#747). Deliberately NOT `SANDBOX_LABEL`:
        // that one is the worker substrate's, and `local down` reaps by it.
        args.push("--label".into());
        args.push(CLI_MANAGED_LABEL.into());
        args.push("--label".into());
        args.push(RUNNER_COMPONENT_LABEL.into());
        args.push("--label".into());
        args.push(format!("{SNAPSHOT_VOLUME_LABEL}={volume}"));
        if self.fake_model {
            args.push("-e".into());
            args.push(format!("{}=1", env_keys::CURIE_FAKE_MODEL));
        }
        if let Some(model) = &self.model {
            args.push("-e".into());
            args.push(format!("{}={model}", env_keys::CURIE_MODEL));
        }
        if let Some(url) = &self.model_base_url {
            args.push("-e".into());
            args.push(format!("{}={url}", env_keys::ANTHROPIC_BASE_URL));
        }
        if let Some(network) = &self.network {
            args.push("--network".into());
            args.push(network.clone());
        }
        if let Some(endpoint) = &self.otel_endpoint {
            args.push("-e".into());
            args.push(format!(
                "{}={endpoint}",
                env_keys::OTEL_EXPORTER_OTLP_ENDPOINT
            ));
        }
        for var in &self.passthrough_env {
            if std::env::var_os(var).is_some()
                || self.docker_env.iter().any(|(name, _)| name == var)
            {
                args.push("-e".into());
                args.push(var.clone());
            }
        }
        args.push(self.image.clone());
        args
    }
}

/// Run a docker subcommand, returning trimmed stdout; stderr on failure.
pub async fn docker(args: &[String]) -> Result<String> {
    docker_with_env(args, &[]).await
}

/// Run a docker subcommand with extra environment values supplied only to the
/// Docker CLI child process.
pub async fn docker_with_env(args: &[String], env: &[(String, String)]) -> Result<String> {
    let (status, stdout, stderr) = docker_capture_with_env(args, env).await?;
    if !status.success() {
        bail!(
            "docker {} failed ({}): {}",
            args.first().map(String::as_str).unwrap_or(""),
            status,
            stderr
        );
    }
    Ok(stdout)
}

fn docker_operator_error(source: anyhow::Error, message: &str) -> anyhow::Error {
    crate::exit::operator_context(
        source,
        message,
        Some(
            "Run `docker info` to verify Docker is installed and the daemon is running, then retry."
                .to_string(),
        ),
    )
}

/// Run a docker subcommand and capture its status plus both output streams.
///
/// A check container's nonzero verdict is data, so unlike [`docker`] this does
/// not turn an unsuccessful child exit into an error. Failure to invoke Docker
/// remains an error.
pub async fn docker_capture(args: &[String]) -> Result<(std::process::ExitStatus, String, String)> {
    docker_capture_with_env(args, &[]).await
}

pub async fn docker_capture_with_env(
    args: &[String],
    env: &[(String, String)],
) -> Result<(std::process::ExitStatus, String, String)> {
    let mut cmd = Command::new("docker");
    cmd.args(args);
    for (name, value) in env {
        cmd.env(name, value);
    }
    let output = cmd
        .output()
        .await
        .context("failed to invoke docker; is Docker installed and on PATH?")
        .map_err(|err| docker_operator_error(err, "Docker is unavailable for this command."))?;
    Ok((
        output.status,
        String::from_utf8_lossy(&output.stdout).trim().to_string(),
        String::from_utf8_lossy(&output.stderr).trim().to_string(),
    ))
}

const SNAPSHOT_COMPONENT_LABEL: &str = "curietech.ai/component=skill-snapshot";
const SNAPSHOT_OWNER_LABEL: &str = "curietech.ai/snapshot-owner";
const SNAPSHOT_VOLUME_LABEL: &str = "curietech.ai/snapshot-volume";
const CONNECTOR_SECRET_COMPONENT_LABEL: &str = "curietech.ai/component=connector-secret";
pub const CONNECTOR_SECRET_RUN_LABEL_KEY: &str = "curietech.ai/credential-run";
pub const CONNECTOR_SECRET_VOLUME_LABEL_KEY: &str = "curietech.ai/credential-volume";

enum VolumeInput<'a> {
    Directory(&'a Path),
    Archive(Vec<u8>),
}

async fn copy_archive_to_volume(archive: Vec<u8>, destination: &str) -> Result<()> {
    use std::process::Stdio;
    use tokio::io::AsyncWriteExt;

    let mut child = Command::new("docker")
        .args(["cp", "-a", "-", destination])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .context("could not start Docker credential copy")?;
    let mut stdin = child
        .stdin
        .take()
        .context("Docker credential copy has no stdin")?;
    let write = stdin.write_all(&archive).await;
    drop(stdin);
    let status = child
        .wait()
        .await
        .context("could not wait for Docker credential copy")?;
    write.context("could not stream connector credentials to Docker")?;
    if !status.success() {
        bail!("Docker credential copy failed ({status})");
    }
    Ok(())
}

async fn seed_volume(
    image: &str,
    volume: &str,
    target: &str,
    user: &str,
    labels: &[String],
    input: VolumeInput<'_>,
) -> Result<()> {
    let helper = format!("{volume}-seed");
    let mut create = vec!["volume".into(), "create".into()];
    for label in labels {
        create.extend(["--label".into(), label.clone()]);
    }
    create.push(volume.into());
    docker(&create).await?;
    let mut create = vec![
        "create".into(),
        "--name".into(),
        helper.clone(),
        "--network".into(),
        "none".into(),
        "--user".into(),
        user.into(),
        "--entrypoint".into(),
        "/curie-copy-unused".into(),
        "--read-only".into(),
        "--cap-drop".into(),
        "ALL".into(),
        "--security-opt".into(),
        "no-new-privileges".into(),
    ];
    for label in labels {
        create.extend(["--label".into(), label.clone()]);
    }
    create.extend([
        "--mount".into(),
        format!("type=volume,source={volume},target={target},volume-nocopy"),
        image.into(),
    ]);
    docker(&create).await?;
    let copy = match input {
        VolumeInput::Directory(directory) => docker(&[
            "cp".into(),
            format!("{}/.", directory.display()),
            format!("{helper}:{target}"),
        ])
        .await
        .map(|_| ()),
        VolumeInput::Archive(archive) => {
            copy_archive_to_volume(archive, &format!("{helper}:{target}")).await
        }
    };
    let remove = docker(&["rm".into(), "-f".into(), "-v".into(), helper]).await;
    copy?;
    remove?;
    Ok(())
}

/// Copy client-side snapshot bytes through Docker's API into a private volume.
async fn prepare_snapshot_volume(image: &str, snapshot: &Path, owner: &str) -> Result<String> {
    let volume = format!("curie-snapshot-{}", uuid::Uuid::new_v4());
    let prepare = seed_volume(
        image,
        &volume,
        "/plugin",
        "0:0",
        &[
            CLI_MANAGED_LABEL.into(),
            SNAPSHOT_COMPONENT_LABEL.into(),
            format!("{SNAPSHOT_OWNER_LABEL}={owner}"),
            format!("{SNAPSHOT_VOLUME_LABEL}={volume}"),
        ],
        VolumeInput::Directory(snapshot),
    )
    .await;
    if let Err(err) = prepare {
        let cleanup = cleanup_snapshot_volume(&volume).await;
        return Err(match cleanup {
            Ok(()) => err.context("copying the bundle snapshot to Docker"),
            Err(cleanup) => err.context(format!(
                "copying the bundle snapshot to Docker; cleanup failed: {cleanup}"
            )),
        });
    }
    Ok(volume)
}

/// Remove only a volume carrying both CLI ownership and snapshot component labels.
async fn remove_snapshot_volume(volume: &str) -> Result<()> {
    let (status, labels, stderr) = docker_capture(&[
        "volume".into(),
        "inspect".into(),
        "--format".into(),
        "{{index .Labels \"curietech.ai/managed-by\"}} {{index .Labels \"curietech.ai/component\"}}".into(),
        volume.into(),
    ])
    .await?;
    if !status.success() {
        if stderr.to_ascii_lowercase().contains("no such volume") {
            return Ok(());
        }
        bail!("could not inspect snapshot volume '{volume}': {stderr}");
    }
    if !snapshot_volume_owned(&labels) {
        bail!("refusing to remove volume '{volume}' without snapshot ownership labels");
    }
    docker(&["volume".into(), "rm".into(), volume.into()])
        .await
        .map(|_| ())
}

fn snapshot_volume_owned(labels: &str) -> bool {
    labels == "curie-cli skill-snapshot"
}

/// Release partial startup containers and their uniquely owned snapshot volume.
async fn cleanup_snapshot_volume(volume: &str) -> Result<()> {
    let report = reap_filtered(&[
        ("label", CLI_MANAGED_LABEL),
        ("label", &format!("{SNAPSHOT_VOLUME_LABEL}={volume}")),
    ])
    .await;
    let removal = remove_snapshot_volume(volume).await;
    if let Some(err) = report.error {
        bail!("snapshot container cleanup failed: {err}; volume cleanup: {removal:?}");
    }
    removal
}

/// Discover a stopped runner's remaining volumes from its existing session identity.
fn session_snapshot_volumes_args(owner: &str) -> Vec<String> {
    vec![
        "volume".into(),
        "ls".into(),
        "-q".into(),
        "--filter".into(),
        format!("label={CLI_MANAGED_LABEL}"),
        "--filter".into(),
        format!("label={SNAPSHOT_COMPONENT_LABEL}"),
        "--filter".into(),
        format!("label={SNAPSHOT_OWNER_LABEL}={owner}"),
    ]
}

pub async fn remove_session_snapshot_volumes(owner: &str) -> Result<()> {
    let volumes = docker(&session_snapshot_volumes_args(owner)).await?;
    for volume in volumes.lines().filter(|line| !line.is_empty()) {
        remove_snapshot_volume(volume).await?;
    }
    Ok(())
}

pub async fn prepare_connector_secret_volume(
    volumes: &crate::connector_build::ConnectorSecretVolumes,
    connector: &str,
    spec: &crate::connector_build::ConnectorSpecDecl,
    image: &str,
    identity: &crate::connector_build::ConnectorScope,
    project: &str,
    secret_values: &std::collections::BTreeMap<String, String>,
) -> Result<()> {
    use crate::connector_build as cb;

    let mounts = volumes.mounts(connector, spec)?;
    let Some(first) = mounts.first() else {
        return Ok(());
    };
    let mut archive = tar::Builder::new(Vec::new());
    for ((key, _), mount) in spec.secret_files.iter().zip(&mounts) {
        let value = secret_values
            .get(key)
            .ok_or_else(|| cb::missing_secrets_error(std::slice::from_ref(key)))?;
        let mut header = tar::Header::new_gnu();
        header.set_size(value.len() as u64);
        header.set_mode(0o400);
        header.set_uid(u64::from(cb::CONNECTOR_UID));
        header.set_gid(u64::from(cb::CONNECTOR_UID));
        header.set_mtime(0);
        header.set_cksum();
        archive
            .append_data(&mut header, &mount.subpath, value.as_bytes())
            .context("could not prepare connector credential transfer")?;
    }
    let archive = archive
        .into_inner()
        .context("could not finish connector credential transfer")?;
    let mut labels = vec![
        CLI_MANAGED_LABEL.into(),
        CONNECTOR_SECRET_COMPONENT_LABEL.into(),
        connector_project_label(project),
    ];
    labels.extend(
        connector_identity_labels(
            &identity.agent,
            &cb::object_name(&identity.release, &identity.agent, connector),
        )
        .into_iter()
        .chain(volumes.labels(connector))
        .map(|(key, value)| format!("{key}={value}")),
    );
    seed_volume(
        image,
        &first.volume,
        "/curie-secrets",
        CONNECTOR_UID,
        &labels,
        VolumeInput::Archive(archive),
    )
    .await
}

async fn remove_connector_secret_volume(volume: &str) -> Result<()> {
    let (status, labels, stderr) = docker_capture(&[
        "volume".into(),
        "inspect".into(),
        "--format".into(),
        "{{index .Labels \"curietech.ai/managed-by\"}} {{index .Labels \"curietech.ai/component\"}}".into(),
        volume.into(),
    ])
    .await?;
    if !status.success() {
        if stderr.to_ascii_lowercase().contains("no such volume") {
            return Ok(());
        }
        bail!("could not inspect connector credential volume '{volume}': {stderr}");
    }
    if labels != "curie-cli connector-secret" {
        bail!("refusing to remove volume '{volume}' without connector credential ownership labels");
    }
    docker(&["volume".into(), "rm".into(), volume.into()]).await?;
    Ok(())
}

async fn remove_connector_secret_volumes(
    project: &str,
    agent: Option<&str>,
    run_id: Option<&str>,
) -> Result<()> {
    let mut args = vec![
        "volume".into(),
        "ls".into(),
        "-q".into(),
        "--filter".into(),
        format!("label={CLI_MANAGED_LABEL}"),
        "--filter".into(),
        format!("label={CONNECTOR_SECRET_COMPONENT_LABEL}"),
        "--filter".into(),
        format!("label={}", connector_project_label(project)),
    ];
    if let Some(agent) = agent {
        args.extend([
            "--filter".into(),
            format!("label={}", connector_agent_label(agent)),
        ]);
    }
    if let Some(run_id) = run_id {
        args.extend([
            "--filter".into(),
            format!("label={CONNECTOR_SECRET_RUN_LABEL_KEY}={run_id}"),
        ]);
    }
    let volumes = docker(&args).await?;
    let mut problems = Vec::new();
    for volume in volumes.lines().filter(|line| !line.is_empty()) {
        if let Err(err) = remove_connector_secret_volume(volume).await {
            problems.push(err.to_string());
        }
    }
    if !problems.is_empty() {
        bail!(
            "connector credential cleanup failed: {}",
            problems.join("; ")
        );
    }
    Ok(())
}

pub async fn cleanup_connector_run(project: &str, agent: &str, run_id: &str) -> Result<()> {
    let report = reap_filtered(&[
        ("label", CLI_MANAGED_LABEL),
        ("label", &connector_project_label(project)),
        ("label", &connector_agent_label(agent)),
        (
            "label",
            &format!("{CONNECTOR_SECRET_RUN_LABEL_KEY}={run_id}"),
        ),
    ])
    .await;
    let volumes = remove_connector_secret_volumes(project, Some(agent), Some(run_id)).await;
    if let Some(err) = report.error {
        bail!("connector cleanup failed: {err}; credential volume cleanup: {volumes:?}");
    }
    volumes
}

pub async fn connector_secret_volumes_for_agent(project: &str, agent: &str) -> Result<Vec<String>> {
    let listing = docker(&agent_connectors_argv(project, agent)).await?;
    let mut volumes = std::collections::BTreeSet::new();
    for container in parse_agent_connectors(&listing) {
        if let Some(volume) = container_connector_secret_volume(&container.id).await? {
            volumes.insert(volume);
        }
    }
    Ok(volumes.into_iter().collect())
}

pub async fn release_unused_connector_secret_volumes(volumes: &[String]) -> Result<()> {
    let mut problems = Vec::new();
    for volume in volumes {
        let removal = async {
            let users = docker(&[
                "ps".into(),
                "-a".into(),
                "-q".into(),
                "--filter".into(),
                format!("volume={volume}"),
            ])
            .await?;
            if users.is_empty() {
                remove_connector_secret_volume(volume).await?;
            }
            Ok::<(), anyhow::Error>(())
        }
        .await;
        if let Err(err) = removal {
            problems.push(err.to_string());
        }
    }
    if !problems.is_empty() {
        bail!(
            "connector credential cleanup failed: {}",
            problems.join("; ")
        );
    }
    Ok(())
}

/// Boot with an immutable snapshot copied through Docker's API.
pub async fn start_runner(spec: &StartSpec) -> Result<String> {
    let volume = prepare_snapshot_volume(
        &spec.image,
        &spec.plugin_dir,
        &format!("{}:{}", spec.container_name, spec.session_id),
    )
    .await?;
    let result = docker_with_env(&spec.run_args(&volume), &spec.docker_env).await;
    match result {
        Ok(id) => Ok(id),
        Err(err) => {
            if let Err(cleanup) = cleanup_snapshot_volume(&volume).await {
                return Err(err.context(format!("snapshot cleanup failed: {cleanup}")));
            }
            Err(err)
        }
    }
}

pub async fn run_check(spec: &CheckSpec) -> Result<(std::process::ExitStatus, String, String)> {
    let volume = prepare_snapshot_volume(
        &spec.image,
        Path::new(&spec.plugin_dir),
        &format!("check-{}", uuid::Uuid::new_v4()),
    )
    .await?;
    let result = docker_capture(&spec.run_args(&volume)).await;
    if let Err(cleanup) = cleanup_snapshot_volume(&volume).await {
        return Err(match result {
            Ok(_) => cleanup.context("releasing the check snapshot"),
            Err(err) => err.context(format!("check snapshot cleanup failed: {cleanup}")),
        });
    }
    result
}

/// The bounded window for resolving the actual Docker IDs of local Compose
/// connector services after `compose up` completes. It is separate from the
/// final readiness observation because resolution scales with connector count.
pub(crate) const CONNECTOR_ID_RESOLUTION_TIMEOUT: Duration = Duration::from_secs(10);

/// The read-only final readiness observation window after local Compose IDs
/// have resolved. It confirms successful starts without extending the startup
/// window, and a failed Compose start remains failed even when this pass finds
/// ready containers.
pub(crate) const CONNECTOR_DIAGNOSTIC_TIMEOUT: Duration = Duration::from_secs(5);

const CONNECTOR_STABLE_RUNNING_FOR: Duration = Duration::from_secs(2);
const CONNECTOR_INSPECT_FORMAT: &str = "{{.State.Status}}\t{{.State.Running}}\t{{.State.Restarting}}\t{{.State.ExitCode}}\t{{.RestartCount}}\t{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}";

#[derive(Debug)]
struct ConnectorRuntimeState {
    status: String,
    running: bool,
    restarting: bool,
    exit_code: i32,
    restart_count: u64,
    health: Option<String>,
}

#[derive(Default)]
struct ConnectorWaitState {
    restart_count: Option<u64>,
    running_since: Option<Instant>,
}

fn connector_readiness_error(message: String) -> anyhow::Error {
    let remedy = "check the connector configuration and logs, then retry".to_string();
    let source = anyhow::Error::from(
        crate::exit::CliError::failure(message.clone()).with_fix(remedy.clone()),
    );
    crate::exit::operator_context(source, message, Some(remedy))
}

fn connector_readiness_failure(container: &str, reason: &str) -> anyhow::Error {
    connector_readiness_error(format!(
        "connector '{container}' failed to become ready: {reason}"
    ))
}

fn connector_readiness_failures(containers: &[String], reason: &str) -> anyhow::Error {
    if containers.len() == 1 {
        return connector_readiness_failure(&containers[0], reason);
    }
    let names = if containers.is_empty() {
        "connector".to_string()
    } else {
        containers
            .iter()
            .map(|container| format!("'{container}'"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    connector_readiness_error(format!(
        "connectors {names} failed to become ready: {reason}"
    ))
}

/// Preserve a failed Compose outcome even when its short diagnostic pass finds
/// only ready containers, such as when a pre-existing container survived a
/// failed update.
pub(crate) fn connector_compose_start_failure(containers: &[String]) -> anyhow::Error {
    let names = containers
        .iter()
        .map(|container| format!("'{container}'"))
        .collect::<Vec<_>>()
        .join(", ");
    connector_readiness_error(format!(
        "Docker Compose startup did not complete successfully for declared connectors: {names}"
    ))
}

fn connector_readiness_timeout(
    containers: &[(String, String)],
    last_pending: &[String],
) -> anyhow::Error {
    let pending = if last_pending.is_empty() {
        containers
            .iter()
            .map(|(display_name, _)| display_name.clone())
            .collect::<Vec<_>>()
    } else {
        last_pending.to_vec()
    };
    connector_readiness_failures(
        &pending,
        "timed out waiting for readiness before the deadline",
    )
}

fn build_connector_inspect_command(inspect_refs: &[&str]) -> crate::ops::OpsCommand {
    let mut args = Vec::with_capacity(3 + inspect_refs.len());
    args.push("inspect".into());
    args.push("--format".into());
    args.push(CONNECTOR_INSPECT_FORMAT.into());
    for inspect_ref in inspect_refs {
        args.push((*inspect_ref).to_string());
    }
    crate::connector_build::plain_command("docker", args)
}

fn parse_connector_runtime_state_line(
    display_name: &str,
    line: &str,
) -> Result<ConnectorRuntimeState> {
    let mut fields = line.trim().split('\t');
    let status = fields.next().map(str::to_string);
    let running = fields.next().and_then(|field| field.parse::<bool>().ok());
    let restarting = fields.next().and_then(|field| field.parse::<bool>().ok());
    let exit_code = fields.next().and_then(|field| field.parse::<i32>().ok());
    let restart_count = fields.next().and_then(|field| field.parse::<u64>().ok());
    let health = fields.next().map(str::to_string);
    if fields.next().is_some()
        || status.is_none()
        || running.is_none()
        || restarting.is_none()
        || exit_code.is_none()
        || restart_count.is_none()
        || health.is_none()
    {
        return Err(connector_readiness_failure(
            display_name,
            "Docker returned an unreadable readiness state",
        ));
    }

    Ok(ConnectorRuntimeState {
        status: status.expect("validated above"),
        running: running.expect("validated above"),
        restarting: restarting.expect("validated above"),
        exit_code: exit_code.expect("validated above"),
        restart_count: restart_count.expect("validated above"),
        health: match health.expect("validated above").as_str() {
            "none" => None,
            value => Some(value.to_string()),
        },
    })
}

fn parse_batched_connector_runtime_states(
    containers: &[(String, String)],
    stdout: &str,
) -> Result<Vec<ConnectorRuntimeState>> {
    let trimmed = stdout.trim_end_matches(['\r', '\n']);
    let lines: Vec<&str> = if trimmed.is_empty() {
        Vec::new()
    } else {
        trimmed.lines().collect()
    };
    if lines.len() != containers.len() {
        let names: Vec<String> = containers
            .iter()
            .map(|(display_name, _)| display_name.clone())
            .collect();
        return Err(connector_readiness_failures(
            &names,
            "Docker returned an unreadable readiness state",
        ));
    }
    containers
        .iter()
        .zip(lines)
        .map(|((display_name, _), line)| parse_connector_runtime_state_line(display_name, line))
        .collect()
}

async fn inspect_connector_runtime_state(
    display_name: &str,
    inspect_ref: &str,
    deadline: Instant,
) -> Result<Option<ConnectorRuntimeState>> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining == Duration::ZERO {
        return Ok(None);
    }
    let command = build_connector_inspect_command(&[inspect_ref]);
    let captured = match tokio::time::timeout(remaining, crate::ops::run_capture(&command)).await {
        Ok(captured) => captured,
        Err(_) => return Ok(None),
    };
    let (ok, stdout, _stderr) = captured.map_err(|_| {
        connector_readiness_failure(display_name, "Docker could not inspect its readiness state")
    })?;
    if !ok {
        return Err(connector_readiness_failure(
            display_name,
            "Docker could not inspect its readiness state",
        ));
    }
    Ok(Some(parse_connector_runtime_state_line(
        display_name,
        &stdout,
    )?))
}

async fn inspect_connectors_runtime_states(
    containers: &[(String, String)],
    deadline: Instant,
) -> Result<Option<Vec<ConnectorRuntimeState>>> {
    if containers.len() == 1 {
        let (display_name, inspect_ref) = &containers[0];
        return Ok(
            inspect_connector_runtime_state(display_name, inspect_ref, deadline)
                .await?
                .map(|state| vec![state]),
        );
    }
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining == Duration::ZERO {
        return Ok(None);
    }
    let refs: Vec<&str> = containers
        .iter()
        .map(|(_, inspect_ref)| inspect_ref.as_str())
        .collect();
    let command = build_connector_inspect_command(&refs);
    let captured = match tokio::time::timeout(remaining, crate::ops::run_capture(&command)).await {
        Ok(captured) => captured,
        Err(_) => return Ok(None),
    };
    let (ok, stdout, _stderr) = captured.map_err(|_| {
        let names: Vec<String> = containers
            .iter()
            .map(|(display_name, _)| display_name.clone())
            .collect();
        connector_readiness_failures(&names, "Docker could not inspect its readiness state")
    })?;
    if ok {
        if let Ok(states) = parse_batched_connector_runtime_states(containers, &stdout) {
            return Ok(Some(states));
        }
    }
    // When a batched inspect fails or returns an unexpected line count, probe
    // individually to attribute the failure to the exact connector.
    let mut states = Vec::with_capacity(containers.len());
    for (display_name, inspect_ref) in containers {
        let Some(state) =
            inspect_connector_runtime_state(display_name, inspect_ref, deadline).await?
        else {
            return Ok(None);
        };
        states.push(state);
    }
    Ok(Some(states))
}

/// Wait for every named connector started by one command to prove process
/// readiness. Health checked containers require Docker's `healthy` state;
/// containers without a health check must stay running continuously for two
/// seconds. The deadline covers every inspect subprocess, which is killed if
/// the timed-out future is dropped by `ops::run_capture`.
pub(crate) async fn wait_for_connectors_ready(
    containers: &[(String, String)],
    timeout: Duration,
) -> Result<()> {
    if containers.is_empty() {
        return Ok(());
    }
    for (display_name, inspect_ref) in containers {
        if inspect_ref.is_empty() {
            return Err(connector_readiness_failure(
                display_name,
                "its container was not created",
            ));
        }
    }
    let mut states: Vec<ConnectorWaitState> = (0..containers.len())
        .map(|_| ConnectorWaitState::default())
        .collect();
    let mut last_pending: Vec<String> = containers
        .iter()
        .map(|(display_name, _)| display_name.clone())
        .collect();
    // Arm the one shared clock only when readiness observation begins. Secret
    // staging and sequential container startup therefore consume none of the
    // configured readiness window.
    let deadline = Instant::now() + timeout;

    loop {
        if Instant::now() >= deadline {
            return Err(connector_readiness_timeout(containers, &last_pending));
        }

        let Some(runtime_states) = inspect_connectors_runtime_states(containers, deadline).await?
        else {
            return Err(connector_readiness_timeout(containers, &last_pending));
        };

        let mut all_ready = true;
        let mut observed_pending = Vec::new();
        for (((display_name, _), wait_state), state) in
            containers.iter().zip(states.iter_mut()).zip(runtime_states)
        {
            if let Some(previous) = wait_state.restart_count {
                if previous != state.restart_count {
                    return Err(connector_readiness_failure(
                        display_name,
                        "its restart count changed during startup",
                    ));
                }
            } else {
                wait_state.restart_count = Some(state.restart_count);
            }

            if state.restarting || state.status == "restarting" {
                return Err(connector_readiness_failure(
                    display_name,
                    "it is restarting during startup",
                ));
            }
            if matches!(state.status.as_str(), "exited" | "dead") {
                return Err(connector_readiness_failure(
                    display_name,
                    &format!("it exited with code {}", state.exit_code),
                ));
            }
            if state.health.as_deref() == Some("unhealthy") {
                return Err(connector_readiness_failure(
                    display_name,
                    "its health check reported unhealthy",
                ));
            }

            match state.health.as_deref() {
                Some("healthy") if state.running => {
                    wait_state.running_since = None;
                }
                Some("starting") | Some("healthy") => {
                    all_ready = false;
                    observed_pending.push(display_name.clone());
                    wait_state.running_since = None;
                }
                Some(_) => {
                    return Err(connector_readiness_failure(
                        display_name,
                        "its health check returned an unknown state",
                    ));
                }
                None if state.running => {
                    let running_since = wait_state.running_since.get_or_insert_with(Instant::now);
                    if running_since.elapsed() < CONNECTOR_STABLE_RUNNING_FOR {
                        all_ready = false;
                        observed_pending.push(display_name.clone());
                    }
                }
                None => {
                    all_ready = false;
                    observed_pending.push(display_name.clone());
                    wait_state.running_since = None;
                }
            }
        }

        if all_ready {
            return Ok(());
        }

        last_pending = observed_pending;

        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining == Duration::ZERO {
            return Err(connector_readiness_timeout(containers, &last_pending));
        }
        tokio::time::sleep(Duration::from_millis(200).min(remaining)).await;
    }
}

/// Create a docker network. Returns `Ok(true)` when this call created it and
/// `Ok(false)` when the network already existed, so the caller only claims
/// ownership (and thus teardown responsibility) for networks it actually made.
pub async fn create_network(name: &str) -> Result<bool> {
    let args = ["network".into(), "create".into(), name.to_string()];
    let (status, _stdout, stderr) = docker_capture(&args).await?;
    if status.success() {
        return Ok(true);
    }
    if stderr.contains("already exists") {
        return Ok(false);
    }
    bail!("docker network create failed ({}): {}", status, stderr)
}

pub async fn remove_network(name: &str) -> Result<()> {
    docker(&["network".into(), "rm".into(), name.to_string()])
        .await
        .map(|_| ())
}

/// The named volume that persists an ollama container's model cache
/// (`/root/.ollama`) across `skill down`/`skill up`, so a repeat demo reuses
/// the pulled model instead of re-downloading it.
pub fn ollama_volume(container: &str) -> String {
    format!("{container}-data")
}

// ---------------------------------------------------------------------------
// Local-model preflight (ADR 0093, issue #1183)
// ---------------------------------------------------------------------------

/// The download `--local-model` used to trigger implicitly for the pinned image.
/// Stated in the preflight failure so the operator sees the bill before paying
/// it; `DEFAULT_OLLAMA_IMAGE`'s tag is what this measures.
pub const OLLAMA_IMAGE_DOWNLOAD_SIZE: &str = "~8.9 GB";

/// The characters an Ollama reference segment may contain (#1254). An allowlist,
/// not a denylist of shell metacharacters: a denylist has to enumerate every
/// dangerous byte for every consumer downstream, and gets it wrong the first time
/// a new consumer appears. This is what Ollama itself accepts in a registry host,
/// namespace, name or tag.
fn is_model_segment_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_')
}

/// Reject an Ollama model reference that is not one (#1254).
///
/// The preflight this guards (`preflight_local_model`) exists to stop an implicit
/// multi-GB download, and a reference carrying shell metacharacters used to defeat
/// it outright: `--local-model 'missing; true #'` made the probe's `test -e` exit 0
/// regardless, the guard reported the model present, and `compose up` performed
/// exactly the download ADR-0093 forbids.
///
/// The probe no longer builds a shell command out of this value, so injection is
/// structurally impossible there now. This validator is the other half, and it is
/// worth having on its own terms: the value also reaches `CURIE_MODEL` in the
/// compose env, where `ollama-pull` expands it inside a container, and it will
/// reach whatever consumer is added next. Rejecting a nonsense reference at the
/// argument boundary is cheaper than auditing every future site, and it turns a
/// silent wrong answer into an error the operator can read.
///
/// Args:
///   model: the raw `--local-model` value.
///
/// Returns:
///   `Ok(())` when the reference is well-formed, otherwise an error naming the
///   offending character and the grammar.
pub fn validate_model_ref(model: &str) -> Result<()> {
    if model.is_empty() {
        bail!("model reference is empty; expected something like `qwen3:4b`");
    }
    // Segment the same way `model_manifest_path` does, so a reference this accepts
    // is exactly a reference that function can map to a path. The two are a pair;
    // validating a different grammar than the one we then parse is how a validator
    // ends up guarding nothing.
    let (name, tag) = match model.rsplit_once(':') {
        Some((n, t)) if !t.contains('/') => (n, t),
        _ => (model, "latest"),
    };
    if tag.is_empty() {
        bail!("model reference `{model}` has an empty tag; expected e.g. `qwen3:4b`");
    }
    // A registry host may carry a port, and only there: `localhost:5000/org/repo`
    // is a reference `model_manifest_path` maps to `localhost:5000/org/repo/latest`.
    // Accepting the colon only in that position keeps the validator's grammar equal
    // to the parser's rather than merely close to it.
    let segments: Vec<&str> = name.split('/').collect();
    let host_is_ported = segments.len() >= 3;
    let named: Vec<(&str, &str)> = segments
        .iter()
        .enumerate()
        .flat_map(|(i, seg)| match seg.split_once(':') {
            Some((host, port)) if i == 0 && host_is_ported => {
                vec![("registry host", host), ("registry port", port)]
            }
            _ => vec![("name segment", *seg)],
        })
        .collect();
    for (label, part) in [("tag", tag)].into_iter().chain(named) {
        if part.is_empty() {
            bail!("model reference `{model}` has an empty {label}");
        }
        if let Some(bad) = part.chars().find(|c| !is_model_segment_char(*c)) {
            bail!(
                "model reference `{model}` contains {bad:?} in a {label}; \
                 only letters, digits, `.`, `-` and `_` are allowed, \
                 separated by `/` with an optional `:tag` (e.g. `qwen3:4b`)"
            );
        }
        // Every character of `..` is on the allowlist above, so the #1254 grammar
        // waved it through -- and `model_manifest_path` then joined it verbatim
        // into a path the probe's `test -e` resolves for real, letting any
        // existing file answer "already pulled" (#1363). The rule is stated
        // POSITIVELY -- a name contains a letter or a digit -- rather than as a
        // denylist of `.` and `..`, because a denylist has to enumerate every
        // spelling of "this is a path operator, not a name" and misses the next
        // one. Ollama has no such reference either way.
        if !part.chars().any(|c| c.is_ascii_alphanumeric()) {
            bail!(
                "model reference `{model}` has a {label} (`{part}`) with no letter or \
                 digit; a segment like `.` or `..` is a path operator, not a name, and \
                 the presence probe would resolve it against the real filesystem"
            );
        }
    }
    // The grammar and the path it composes are a pair, and only the second one is
    // what the probe acts on. Checking where the reference LANDS closes the class
    // rather than the one spelling of it that was reported: this holds for any
    // future loosening of the character rule above, and it is the same predicate
    // `model_probe_args` re-checks at the probe boundary.
    let manifest = model_manifest_path(model);
    if !manifest_path_is_contained(&manifest) {
        bail!(
            "model reference `{model}` composes the manifest path `{manifest}`, \
             which does not stay under `models/manifests/`; it does not name a model"
        );
    }
    Ok(())
}

/// The directory every model manifest lives under, relative to `/root/.ollama`.
/// A composed path that does not land strictly BELOW this is not naming a model.
const MANIFEST_ROOT: [&str; 2] = ["models", "manifests"];

/// Resolve `.` and `..` in a relative path lexically -- no filesystem, no
/// symlinks, just the arithmetic a shell would do (#1363).
///
/// Args:
///   path: a relative, `/`-separated path.
///
/// Returns:
///   The surviving segments, or `None` when a `..` climbs above the root. Climbing
///   above the root is the escape itself, so it is an answer, not an error case to
///   paper over with an empty vector.
fn normalize_relative_path(path: &str) -> Option<Vec<&str>> {
    let mut resolved: Vec<&str> = Vec::new();
    for segment in path.split('/') {
        match segment {
            // A trailing or doubled separator, and `.`, both mean "stay here".
            "" | "." => {}
            ".." => {
                resolved.pop()?;
            }
            name => resolved.push(name),
        }
    }
    Some(resolved)
}

/// Whether a composed manifest path still names something strictly inside
/// `models/manifests/` (#1363).
///
/// Landing ON the prefix counts as an escape, not as containment: the
/// `models/manifests` directory exists in any volume Ollama has ever written to,
/// so `test -e` on it answers "present" for a model that was never pulled. That
/// is exactly what `--local-model '..:..'` composes.
///
/// Args:
///   path: a manifest path relative to the Ollama data root.
///
/// Returns:
///   `true` when the path resolves to a location below `models/manifests/`.
fn manifest_path_is_contained(path: &str) -> bool {
    match normalize_relative_path(path) {
        Some(resolved) => {
            resolved.len() > MANIFEST_ROOT.len() && resolved.starts_with(&MANIFEST_ROOT)
        }
        None => false,
    }
}

/// Where Ollama stores a model's manifest inside its data directory, relative
/// to `/root/.ollama`. Presence of this path is what "the model is already
/// pulled" means on disk.
///
/// Mirrors Ollama's own naming: a bare `qwen3:4b` is the `library` namespace on
/// the default registry, `ns/name` names a namespace, and three or more
/// segments carry their own registry host. A ref with no tag is `latest`, the
/// same default `ollama pull` applies.
///
/// Args:
///   model: an Ollama model reference, e.g. `qwen3:4b` or `hf.co/org/repo:q4`.
///
/// Returns:
///   The manifest path relative to the Ollama data root, with no leading slash.
pub fn model_manifest_path(model: &str) -> String {
    // Split the tag off the LAST colon so a registry host keeps any port it has.
    let (name, tag) = match model.rsplit_once(':') {
        // A colon inside the final path segment is the tag; one before a `/` is
        // a host port and belongs to the name.
        Some((n, t)) if !t.contains('/') => (n, t),
        _ => (model, "latest"),
    };
    let segments: Vec<&str> = name.split('/').filter(|s| !s.is_empty()).collect();
    let qualified = match segments.len() {
        0 | 1 => format!(
            "registry.ollama.ai/library/{}",
            segments.first().unwrap_or(&"")
        ),
        2 => format!("registry.ollama.ai/{}", segments.join("/")),
        _ => segments.join("/"),
    };
    format!("models/manifests/{qualified}/{tag}")
}

/// Whether an image is already in the local image cache. Offline and fast
/// (measured at ~32ms); a missing image is a clean `false`, not an error, since
/// `docker image inspect` exits nonzero for exactly that case.
pub async fn image_present(image: &str) -> Result<bool> {
    let (status, _out, _err) =
        docker_capture_with_env(&["image".into(), "inspect".into(), image.to_string()], &[])
            .await?;
    Ok(status.success())
}

/// Whether a named volume exists. A volume that was never created cannot hold a
/// model, so this settles the cold case without starting anything.
pub async fn volume_present(volume: &str) -> Result<bool> {
    let (status, _out, _err) = docker_capture_with_env(
        &["volume".into(), "inspect".into(), volume.to_string()],
        &[],
    )
    .await?;
    Ok(status.success())
}

/// Whether `model` is already pulled into `volume`.
///
/// Reads the volume through a throwaway container built from `image` -- the
/// Ollama image the caller has just established is present -- so the probe pulls
/// nothing and needs no second image. On Docker Desktop a volume's host
/// mountpoint lives inside the VM, so mounting it is the only way to look.
///
/// Args:
///   volume: the Docker volume mounted at Ollama's `/root/.ollama`.
///   image: an Ollama image known to be present locally.
///   model: the model reference to look for.
///
/// Returns:
///   `true` when the model's manifest is on disk in that volume.
pub async fn model_present_in_volume(volume: &str, image: &str, model: &str) -> Result<bool> {
    if !volume_present(volume).await? {
        return Ok(false);
    }
    // `model_probe_args` owns both guards -- argv placement against #1254's shell
    // injection, and path containment against #1363's traversal -- and refuses to
    // build a probe it cannot vouch for. Propagating that refusal is the
    // fail-closed answer: an unvouchable reference must not read as "present",
    // which is the reading that skips the download disclosure.
    let (status, _out, _err) =
        docker_capture_with_env(&model_probe_args(volume, image, model)?, &[]).await?;
    Ok(status.success())
}

/// The `docker run` argv for the model-presence probe, pure so the properties
/// #1254 and #1363 turned on are assertable with no daemon.
///
/// Two different holes are closed here, and they are closed in two different
/// ways -- conflating them is how #1363 happened.
///
/// The path is a POSITIONAL ARGUMENT, never text spliced into the command.
/// Interpolating it made `--local-model 'missing; true #'` end the probe's
/// `test -e` early and leave a `true` behind, so the probe exited 0, the guard
/// reported the model present, and `compose up` performed exactly the multi-GB
/// download ADR-0093 exists to prevent (#1254). `"$1"` cannot be reparsed as code
/// no matter what it holds, so THAT hole is genuinely closed by construction.
/// `_` is the conventional `$0` filler.
///
/// Being inert as code is not the same as naming the right file, which is what
/// #1363 cost us: an inert `../../../../etc/hostname` is still a path `test -e`
/// resolves, and any existing file answers "already pulled". Nothing about argv
/// placement can fix that, so containment is CHECKED here rather than assumed --
/// and checked at this boundary, not only at the argument boundary, so the
/// guarantee survives a caller that never ran the validator.
///
/// Args:
///   volume: the Docker volume mounted at Ollama's `/root/.ollama`.
///   image: an Ollama image known to be present locally.
///   model: the model reference to look for.
///
/// Returns:
///   The probe argv, or an error when the reference composes a path outside
///   `models/manifests/`.
pub fn model_probe_args(volume: &str, image: &str, model: &str) -> Result<Vec<String>> {
    let manifest = model_manifest_path(model);
    if !manifest_path_is_contained(&manifest) {
        bail!(
            "refusing to probe for model `{model}`: it composes the manifest path \
             `{manifest}`, which does not stay under `models/manifests/`. A reference \
             whose segments are path operators would let some unrelated existing file \
             answer the presence probe, skipping the download disclosure (#1363)"
        );
    }
    Ok(vec![
        "run".into(),
        "--rm".into(),
        "-v".into(),
        format!("{volume}:/root/.ollama"),
        "--entrypoint".into(),
        "/bin/sh".into(),
        image.to_string(),
        "-c".into(),
        "test -e \"$1\"".into(),
        "_".into(),
        format!("/root/.ollama/{manifest}"),
    ])
}

/// The operator-facing refusal when `--local-model` is asked for assets that are
/// not on the machine (ADR 0093). Pure so its wording is testable: this text is
/// the ONLY place the download is disclosed before it would be spent, which is
/// what makes it load-bearing rather than decoration.
///
/// Args:
///   image: the pinned Ollama image, named when it is the missing one.
///   image_missing: whether the image has to be downloaded.
///   model: the requested model reference, named when it is the missing one.
///   model_missing: whether the model has to be downloaded.
///   fetch_hint: the exact `curie` command that fetches what is missing.
///
/// Returns:
///   A multi-line message naming each missing asset, its cost, and the fix.
pub fn missing_local_model_assets_message(
    image: &str,
    image_missing: bool,
    model: &str,
    model_missing: bool,
    fetch_hint: &str,
) -> String {
    let mut lines = vec![
        "local model assets are not on this machine, and curie does not download them implicitly:"
            .to_string(),
    ];
    if image_missing {
        lines.push(format!(
            "  - docker image  {image}  ({OLLAMA_IMAGE_DOWNLOAD_SIZE})"
        ));
    }
    if model_missing {
        lines.push(format!(
            "  - model         {model}  (size depends on the model; the qwen3:4b default is ~2.5 GB)"
        ));
    }
    lines.push(format!("fetch them now with:\n  {fetch_hint}"));
    lines.push(
        "a first fetch can take ~30 min on a 50 Mbit/s link; once both are cached a re-up is seconds".to_string(),
    );
    lines.join("\n")
}

/// The ADR-0093 refusal as a tagged [`crate::exit::CliError`], so the runnable
/// fetch command reaches an agent in the ADR-0021 `fix` field instead of only
/// inside the prose (#1261). A bare `bail!` classified as Failure with a null
/// `fix`, which is exactly the shape an agent consumer cannot branch on.
///
/// The class stays [`crate::exit::ExitClass::Failure`] (exit 1): the argv was
/// well-formed and `--local-model <m>` is a legitimate request, so this is a
/// machine-state failure and not a usage error -- re-running the same argv after
/// the fetch succeeds, which is the opposite of what exit 2 promises.
///
/// Pure and synchronous on purpose: [`preflight_local_model`] shells out to
/// docker and so is not unit-testable, while this guard -- the part that
/// carries the contract -- is. It also owns the `image_missing || model_missing`
/// decision itself, not just the error shape, so `preflight_local_model` has no
/// refusal branch of its own left to revert to a bare `bail!`: the async docker
/// probing stays there, but everything that carries the ADR-0021 contract lives
/// in this pure, testable function.
///
/// Args:
///   image: the pinned Ollama image, named when it is the missing one.
///   image_missing: whether the image has to be downloaded.
///   model: the requested model reference, named when it is the missing one.
///   model_missing: whether the model has to be downloaded.
///   fetch_hint: the exact `curie` command that fetches what is missing.
///
/// Returns:
///   `Ok(())` when neither asset is missing; otherwise an `Err` whose message
///   is [`missing_local_model_assets_message`] and whose `fix` is `fetch_hint`
///   alone -- the command, not the prose around it.
pub fn refuse_missing_local_model_assets(
    image: &str,
    image_missing: bool,
    model: &str,
    model_missing: bool,
    fetch_hint: &str,
) -> anyhow::Result<()> {
    if !image_missing && !model_missing {
        return Ok(());
    }
    Err(anyhow::Error::from(
        crate::exit::CliError::failure(missing_local_model_assets_message(
            image,
            image_missing,
            model,
            model_missing,
            fetch_hint,
        ))
        .with_fix(fetch_hint),
    ))
}

/// Refuse a `--local-model` run whose assets are not already on the machine
/// (ADR 0093). Shared by `skill up` and `local up` so the two tiers answer the
/// verb the same way (ADR 0041); only the volume and the fix hint differ.
///
/// Escalates only as far as it must: the image check settles the 8.9 GB half in
/// milliseconds, and the volume probe is reached only once the image is known to
/// be present -- so a fully cold machine never pays for it. Strictly offline.
///
/// Args:
///   image: the pinned Ollama image this tier boots.
///   volume: the Docker volume holding this tier's Ollama model cache.
///   model: the requested model reference.
///   fetch_hint: the exact `curie` command that provisions what is missing.
///
/// Returns:
///   `Ok(())` when both assets are present; otherwise whatever
///   [`refuse_missing_local_model_assets`] returns -- exit 1 with the fetch
///   command in the ADR-0021 `fix` field.
pub async fn preflight_local_model(
    image: &str,
    volume: &str,
    model: &str,
    fetch_hint: &str,
) -> Result<()> {
    let image_missing = !image_present(image).await?;
    // Without the image there is no container to read the volume WITH, so the
    // model is reported as missing too rather than probed. That is also the
    // honest answer: a machine with neither asset needs both.
    let model_missing = if image_missing {
        true
    } else {
        !model_present_in_volume(volume, image, model).await?
    };
    refuse_missing_local_model_assets(image, image_missing, model, model_missing, fetch_hint)
}

/// The `docker run` argument vector (after the `docker` executable) that boots
/// the ollama container. A named volume for `/root/.ollama` keeps the pulled
/// model cached across teardown; Docker auto-creates it on first use.
pub fn ollama_run_args(container: &str, network: &str, image: &str) -> Vec<String> {
    vec![
        "run".into(),
        "-d".into(),
        "--name".into(),
        container.to_string(),
        "--network".into(),
        network.to_string(),
        "-v".into(),
        format!("{}:/root/.ollama", ollama_volume(container)),
        // The sidecar is CLI-booted too, so it carries the same managed-by label
        // (#747): without it, `skill down --name <bundle>-ollama` would warn that
        // a container this very code path created may not be ours. No component
        // label: it is not a runner. Never SANDBOX_LABEL, which would put it in
        // `local down`'s reap set.
        "--label".into(),
        CLI_MANAGED_LABEL.into(),
        image.to_string(),
    ]
}

pub async fn run_ollama(container: &str, network: &str, image: &str) -> Result<String> {
    docker(&ollama_run_args(container, network, image)).await
}

pub async fn wait_ollama_ready(container: &str, timeout: Duration) -> Result<()> {
    let started = Instant::now();
    loop {
        let args = [
            "exec".into(),
            container.to_string(),
            "ollama".into(),
            "list".into(),
        ];
        let (status, _stdout, stderr) = docker_capture(&args).await?;
        if status.success() {
            return Ok(());
        }
        if started.elapsed() >= timeout {
            bail!(
                "ollama container '{container}' did not become ready within {}s: {}",
                timeout.as_secs(),
                stderr
            );
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

pub async fn pull_model(container: &str, model: &str) -> Result<()> {
    docker(&[
        "exec".into(),
        container.to_string(),
        "ollama".into(),
        "pull".into(),
        model.to_string(),
    ])
    .await
    .map(|_| ())
}

/// Best-effort container teardown (used for cleanup paths).
async fn container_snapshot_volume(name_or_id: &str) -> Result<Option<String>> {
    let (status, volume, stderr) = docker_capture(&[
        "container".into(),
        "inspect".into(),
        "--format".into(),
        "{{if eq (index .Config.Labels \"curietech.ai/managed-by\") \"curie-cli\"}}{{with index .Config.Labels \"curietech.ai/snapshot-volume\"}}{{.}}{{end}}{{end}}".into(),
        name_or_id.into(),
    ])
    .await?;
    if !status.success() && !stderr.contains("No such") {
        bail!("could not inspect container '{name_or_id}' before teardown: {stderr}");
    }
    Ok((!volume.is_empty()).then_some(volume))
}

async fn container_connector_secret_volume(name_or_id: &str) -> Result<Option<String>> {
    let (status, volume, stderr) = docker_capture(&[
        "container".into(),
        "inspect".into(),
        "--format".into(),
        format!("{{{{if eq (index .Config.Labels \"curietech.ai/managed-by\") \"curie-cli\"}}}}{{{{with index .Config.Labels \"{CONNECTOR_SECRET_VOLUME_LABEL_KEY}\"}}}}{{{{.}}}}{{{{end}}}}{{{{end}}}}"),
        name_or_id.into(),
    ]).await?;
    if !status.success() && !stderr.contains("No such") {
        bail!("could not inspect container '{name_or_id}' before teardown: {stderr}");
    }
    Ok((!volume.is_empty()).then_some(volume))
}

const CLAIM_LABEL_KEY: &str = "curietech.ai/claim";
const CLAIM_ATTEMPT_LABEL_KEY: &str = "curietech.ai/claim-attempt";
const COMPONENT_LABEL_KEY: &str = "curietech.ai/component";
const CLAIM_INPUT_COMPONENTS: &[&str] = &["claim-bundle", "claim-workspace", "claim-attachments"];
pub const SANDBOX_STACK_LABEL_KEY: &str = "curietech.ai/stack";

struct ClaimInputOwner {
    claim: String,
    attempt: String,
}

impl ClaimInputOwner {
    fn from_labels(labels: &serde_json::Value) -> Option<Self> {
        let (managed_key, managed_value) = SANDBOX_LABEL.split_once('=')?;
        if labels.get(managed_key)?.as_str()? != managed_value {
            return None;
        }
        let claim = labels.get(CLAIM_LABEL_KEY)?.as_str()?;
        let attempt = labels.get(CLAIM_ATTEMPT_LABEL_KEY)?.as_str()?;
        if claim.trim().is_empty() || uuid::Uuid::parse_str(attempt).is_err() {
            return None;
        }
        Some(Self {
            claim: claim.to_string(),
            attempt: attempt.to_string(),
        })
    }

    fn matches(&self, other: &Self) -> bool {
        self.claim == other.claim && self.attempt == other.attempt
    }
}

struct ClaimContainerInputs {
    labels: serde_json::Value,
    volumes: Vec<String>,
}

fn named_volume(name: &str) -> bool {
    name.starts_with(|c: char| c.is_ascii_alphanumeric())
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '-'))
}

async fn container_claim_inputs(name_or_id: &str) -> Result<Option<ClaimContainerInputs>> {
    let (status, metadata, stderr) = docker_capture(&[
        "container".into(),
        "inspect".into(),
        "--format".into(),
        "{{json .}}".into(),
        name_or_id.into(),
    ])
    .await?;
    if !status.success() {
        if stderr.to_ascii_lowercase().contains("no such container") {
            return Ok(None);
        }
        bail!("could not inspect container '{name_or_id}' before claim input cleanup: {stderr}");
    }
    let metadata: serde_json::Value =
        serde_json::from_str(&metadata).context("invalid container claim input metadata")?;
    let labels = metadata
        .pointer("/Config/Labels")
        .context("container inspect omitted ownership labels")?
        .clone();
    let mounts = metadata
        .get("Mounts")
        .and_then(serde_json::Value::as_array)
        .context("container inspect omitted mount metadata")?;
    let volumes = mounts
        .iter()
        .filter(|mount| mount.get("Type").and_then(serde_json::Value::as_str) == Some("volume"))
        .filter_map(|mount| mount.get("Name").and_then(serde_json::Value::as_str))
        .filter(|name| named_volume(name))
        .map(str::to_string)
        .collect();
    Ok(Some(ClaimContainerInputs { labels, volumes }))
}

async fn claim_input_volume_labels(volume: &str) -> Result<Option<serde_json::Value>> {
    let (status, labels, stderr) = docker_capture(&[
        "volume".into(),
        "inspect".into(),
        "--format".into(),
        "{{json .Labels}}".into(),
        volume.into(),
    ])
    .await?;
    if !status.success() {
        if stderr.to_ascii_lowercase().contains("no such volume") {
            return Ok(None);
        }
        bail!("could not inspect claim input volume '{volume}': {stderr}");
    }
    serde_json::from_str(&labels)
        .context("invalid claim input volume ownership labels")
        .map(Some)
}

async fn remove_claim_input_volume(
    volume: &str,
    owner: &ClaimInputOwner,
    stack: Option<&str>,
) -> Result<()> {
    if !named_volume(volume) {
        return Ok(());
    }
    let Some(labels) = claim_input_volume_labels(volume).await? else {
        return Ok(());
    };
    let Some(actual) = ClaimInputOwner::from_labels(&labels) else {
        return Ok(());
    };
    if !owner.matches(&actual)
        || !labels
            .get(COMPONENT_LABEL_KEY)
            .and_then(serde_json::Value::as_str)
            .is_some_and(|component| CLAIM_INPUT_COMPONENTS.contains(&component))
        || stack.is_some_and(|stack| {
            labels
                .get(SANDBOX_STACK_LABEL_KEY)
                .and_then(serde_json::Value::as_str)
                != Some(stack)
        })
    {
        return Ok(());
    }
    // Inspect and rm are separate daemon calls. The worker's
    // reap_claim_templates sweep volume-rms the same claim input once this
    // process has removed the runner and the volume is older than the claim
    // timeout plus grace. "no such volume" is that race already won by the
    // other remover, which is the state this call wants.
    let (status, _stdout, stderr) =
        docker_capture(&["volume".into(), "rm".into(), volume.into()]).await?;
    if status.success() || stderr.to_ascii_lowercase().contains("no such volume") {
        return Ok(());
    }
    bail!("docker volume failed ({status}): {stderr}");
}

async fn remove_container_claim_inputs(inputs: ClaimContainerInputs) -> Result<()> {
    if inputs
        .labels
        .get(COMPONENT_LABEL_KEY)
        .and_then(serde_json::Value::as_str)
        != Some("claim-runner")
    {
        return Ok(());
    }
    let Some(owner) = ClaimInputOwner::from_labels(&inputs.labels) else {
        return Ok(());
    };
    let mut problems = Vec::new();
    for volume in inputs.volumes {
        if let Err(err) = remove_claim_input_volume(&volume, &owner, None).await {
            problems.push(err.to_string());
        }
    }
    if !problems.is_empty() {
        bail!("claim input cleanup failed: {}", problems.join("; "));
    }
    Ok(())
}

pub async fn remove_container(name_or_id: &str) -> Result<()> {
    let volume = container_snapshot_volume(name_or_id).await?;
    let credentials = container_connector_secret_volume(name_or_id).await?;
    let claim_inputs = container_claim_inputs(name_or_id).await?;
    docker(&[
        "rm".into(),
        "-f".into(),
        "-v".into(),
        name_or_id.to_string(),
    ])
    .await?;
    if let Some(volume) = volume {
        remove_snapshot_volume(&volume).await?;
    }
    if let Some(volume) = credentials {
        remove_connector_secret_volume(&volume).await?;
    }
    if let Some(inputs) = claim_inputs {
        remove_container_claim_inputs(inputs).await?;
    }
    Ok(())
}

/// The outcome of reaping labeled containers: what was removed, what is still
/// running, and whether the reap could be confirmed clean (#613).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReapReport {
    /// Containers `docker rm -f` confirmed removed (echoed on its stdout, #551).
    pub removed: usize,
    /// Labeled containers still present after the reap, established by re-listing
    /// rather than inferred from the `rm` exit. Non-empty means a failed or
    /// partial removal that must NOT be reported as a clean teardown.
    pub still_present: Vec<String>,
    /// A docker error that made the reap uncertain (the list step failed, the
    /// remove exited nonzero while containers remain, or the confirming re-list
    /// failed). `None` only when the teardown is confirmed clean.
    pub error: Option<String>,
}

async fn labeled_container_ids_filtered(filters: &[(&str, &str)]) -> Result<Vec<String>> {
    let mut list_args: Vec<String> = vec!["ps".into(), "-a".into()];
    for (key, value) in filters {
        list_args.push("--filter".into());
        list_args.push(format!("{key}={value}"));
    }
    list_args.push("-q".into());
    let out = docker(&list_args).await?;
    Ok(out
        .lines()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect())
}

/// Assemble a [`ReapReport`] from the `rm` output and the post-`rm` re-list.
///
/// Pure so the disclosure logic (#613) is testable without a Docker daemon.
/// `still_present` is the ground truth for what is left running: a container
/// that raced away between the two lists is gone from both `removed` (it is not
/// echoed by `rm`, #551) and here, so it is neither over-counted nor falsely
/// reported as leftover. A nonzero `rm` exit whose containers are nonetheless
/// gone (the "No such container" of exactly that race) is therefore clean.
fn reap_report(
    rm_stdout: &str,
    rm_error: Option<String>,
    still_present: Vec<String>,
) -> ReapReport {
    let removed = count_removed(rm_stdout);
    let error = if still_present.is_empty() {
        None
    } else {
        Some(rm_error.unwrap_or_else(|| {
            format!(
                "{} container(s) still running after docker rm -f",
                still_present.len()
            )
        }))
    };
    ReapReport {
        removed,
        still_present,
        error,
    }
}

/// Remove all containers matching a Docker label filter, reporting what was and
/// was not removed.
///
/// Unlike the old best-effort version, neither the list step nor the removal
/// step is collapsed to a silent zero: a list failure, a nonzero `rm`, or a
/// confirming re-list failure is surfaced on [`ReapReport::error`] so a caller
/// (e.g. `local down`) cannot report a clean teardown while runner containers
/// keep holding ports and credentials (#613).
pub async fn reap_labeled(label: &str) -> ReapReport {
    reap_filtered(&[("label", label)]).await
}

pub async fn reap_filtered(filters: &[(&str, &str)]) -> ReapReport {
    let candidates = match labeled_container_ids_filtered(filters).await {
        Ok(ids) => ids,
        Err(e) => {
            return ReapReport {
                removed: 0,
                still_present: Vec::new(),
                error: Some(format!("could not list containers {filters:?}: {e}")),
            }
        }
    };
    if candidates.is_empty() {
        return ReapReport {
            removed: 0,
            still_present: Vec::new(),
            error: None,
        };
    }

    let mut snapshot_volumes = Vec::new();
    let mut snapshot_problems = Vec::new();
    let mut credential_volumes = std::collections::BTreeSet::new();
    let mut claim_inputs = Vec::new();
    for candidate in &candidates {
        match container_snapshot_volume(candidate).await {
            Ok(Some(volume)) => snapshot_volumes.push(volume),
            Ok(None) => {}
            Err(err) => snapshot_problems.push(err.to_string()),
        }
        match container_connector_secret_volume(candidate).await {
            Ok(Some(volume)) => {
                credential_volumes.insert(volume);
            }
            Ok(None) => {}
            Err(err) => snapshot_problems.push(err.to_string()),
        }
        match container_claim_inputs(candidate).await {
            Ok(Some(inputs)) => claim_inputs.push((candidate, inputs)),
            Ok(None) => {}
            Err(err) => snapshot_problems.push(err.to_string()),
        }
    }

    let mut rm_args: Vec<String> = vec!["rm".into(), "-f".into(), "-v".into()];
    rm_args.extend(candidates.iter().cloned());
    // Capture (not `docker`) so a nonzero exit keeps its stdout: `docker rm -f`
    // exits nonzero if ANY id fails, yet still echoes the ids it did remove.
    let (rm_stdout, rm_error) = match docker_capture_with_env(&rm_args, &[]).await {
        Ok((status, stdout, _)) if status.success() => (stdout, None),
        Ok((status, stdout, stderr)) => (
            stdout,
            Some(format!("docker rm -f exited {status}: {}", stderr.trim())),
        ),
        Err(e) => (
            String::new(),
            Some(format!("could not run docker rm -f: {e}")),
        ),
    };

    // Re-list for the ground truth of what is still running.
    let mut report = match labeled_container_ids_filtered(filters).await {
        Ok(still_present) => reap_report(&rm_stdout, rm_error, still_present),
        Err(e) => ReapReport {
            removed: count_removed(&rm_stdout),
            still_present: Vec::new(),
            error: Some(match rm_error {
                Some(r) => format!("{r}; also could not confirm teardown: {e}"),
                None => format!("could not confirm teardown of containers {filters:?}: {e}"),
            }),
        },
    };
    for volume in snapshot_volumes {
        if let Err(err) = remove_snapshot_volume(&volume).await {
            snapshot_problems.push(err.to_string());
        }
    }
    for volume in credential_volumes {
        if let Err(err) = remove_connector_secret_volume(&volume).await {
            snapshot_problems.push(err.to_string());
        }
    }
    for (candidate, inputs) in claim_inputs {
        let removed = if rm_stdout
            .lines()
            .any(|removed| removed.trim() == candidate.as_str())
        {
            true
        } else {
            match container_claim_inputs(candidate).await {
                Ok(None) => true,
                Ok(Some(_)) => false,
                Err(err) => {
                    snapshot_problems.push(err.to_string());
                    false
                }
            }
        };
        if removed {
            if let Err(err) = remove_container_claim_inputs(inputs).await {
                snapshot_problems.push(err.to_string());
            }
        }
    }
    if !snapshot_problems.is_empty() {
        let problems = snapshot_problems.join("; ");
        report.error = Some(match report.error {
            Some(err) => format!("{err}; container volume cleanup: {problems}"),
            None => format!("container volume cleanup: {problems}"),
        });
    }
    report
}

/// Remove this stack's claim input helpers and orphaned named input volumes.
pub async fn cleanup_stack_claim_inputs(stack: &str) -> Result<()> {
    if stack.trim().is_empty() {
        bail!("claim input orphan cleanup requires a nonempty stack identity");
    }
    let stack_label = format!("{SANDBOX_STACK_LABEL_KEY}={stack}");
    let mut problems = Vec::new();
    for component in CLAIM_INPUT_COMPONENTS {
        let component_label = format!("{COMPONENT_LABEL_KEY}={component}");
        let filters = [
            ("label", SANDBOX_LABEL),
            ("label", stack_label.as_str()),
            ("label", component_label.as_str()),
        ];
        match labeled_container_ids_filtered(&filters).await {
            Ok(helpers) => {
                for helper in helpers {
                    let inputs = match container_claim_inputs(&helper).await {
                        Ok(Some(inputs)) => inputs,
                        Ok(None) => continue,
                        Err(err) => {
                            problems.push(err.to_string());
                            continue;
                        }
                    };
                    if ClaimInputOwner::from_labels(&inputs.labels).is_none()
                        || inputs
                            .labels
                            .get(COMPONENT_LABEL_KEY)
                            .and_then(serde_json::Value::as_str)
                            != Some(*component)
                        || inputs
                            .labels
                            .get(SANDBOX_STACK_LABEL_KEY)
                            .and_then(serde_json::Value::as_str)
                            != Some(stack)
                    {
                        continue;
                    }
                    if let Err(err) = remove_container(&helper).await {
                        problems.push(err.to_string());
                    }
                }
            }
            Err(err) => problems.push(err.to_string()),
        }
        let mut args = vec!["volume".into(), "ls".into(), "-q".into()];
        for (key, value) in filters {
            args.extend(["--filter".into(), format!("{key}={value}")]);
        }
        match docker(&args).await {
            Ok(volumes) => {
                for volume in volumes.lines().filter(|name| named_volume(name)) {
                    let labels = match claim_input_volume_labels(volume).await {
                        Ok(Some(labels)) => labels,
                        Ok(None) => continue,
                        Err(err) => {
                            problems.push(err.to_string());
                            continue;
                        }
                    };
                    let Some(owner) = ClaimInputOwner::from_labels(&labels) else {
                        continue;
                    };
                    if let Err(err) = remove_claim_input_volume(volume, &owner, Some(stack)).await {
                        problems.push(err.to_string());
                    }
                }
            }
            Err(err) => problems.push(err.to_string()),
        }
    }
    if !problems.is_empty() {
        bail!("stack claim input cleanup failed: {}", problems.join("; "));
    }
    Ok(())
}

/// The number of containers `docker rm -f` confirmed removed: it echoes one
/// removed id per stdout line. Pure so the teardown-count fix (#551) is testable
/// without a Docker daemon.
fn count_removed(rm_stdout: &str) -> usize {
    rm_stdout
        .lines()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .count()
}

/// The label that worker-local stamps on every runner container it spawns.
pub const SANDBOX_LABEL: &str = "curietech.ai/managed-by=curie-sandbox-substrate";

/// The runner image's short name (the dev/local tag, and the base of the GHCR
/// release ref). One definition (#497) instead of the literal scattered across
/// the artifact resolver, the boot path, and the clap defaults.
pub const RUNNER_IMAGE: &str = "curie-runner";

/// The fixed container name for the single local/skill runner (`skill up` /
/// `local` boot it, `skill down` reaps it). One definition (#497).
pub const RUNNER_CONTAINER_LOCAL: &str = "curie-runner-local";

/// The label every CLI-booted container carries (#747), so a leftover runner is
/// identifiable as ours. Distinct from [`SANDBOX_LABEL`] on purpose: that one is
/// the worker substrate's and drives `local down`'s reap set, which this must
/// not widen.
pub const CLI_MANAGED_LABEL: &str = "curietech.ai/managed-by=curie-cli";

/// The component label on CLI-booted runner containers (#747).
pub const RUNNER_COMPONENT_LABEL: &str = "curietech.ai/component=runner";

/// The key and value halves of [`CLI_MANAGED_LABEL`]. Split from the one
/// declaration rather than restated, so the `--format` read below cannot drift
/// from the `--label` the container is stamped with.
fn cli_managed_label_parts() -> (&'static str, &'static str) {
    CLI_MANAGED_LABEL
        .split_once('=')
        .expect("CLI_MANAGED_LABEL is a key=value pair")
}

/// What Docker reports about the container holding a name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContainerFacts {
    /// The container id, which is what makes a recorded runner identifiable
    /// across boots: a name can be reused by an entirely different container
    /// (#747).
    pub id: String,
    /// Whether it carries [`CLI_MANAGED_LABEL`], i.e. the Curie CLI booted it.
    pub cli_managed: bool,
}

/// Everything one teardown needs to know about the container holding exactly
/// this name, running or stopped. `None` when the name is free.
///
/// Id and label come from ONE `docker ps`, so they cannot disagree because the
/// container was replaced between two probes.
pub async fn container_facts(name: &str) -> Result<Option<ContainerFacts>> {
    let (label_key, label_value) = cli_managed_label_parts();
    let args: Vec<String> = vec![
        "ps".into(),
        "-a".into(),
        "--filter".into(),
        format!("name=^{name}$"),
        "--format".into(),
        format!("{{{{.Names}}}}\t{{{{.ID}}}}\t{{{{.Label \"{label_key}\"}}}}"),
    ];
    let out = docker(&args).await?;
    Ok(out
        .lines()
        .filter_map(|line| {
            let mut fields = line.split('\t');
            Some((fields.next()?.trim(), fields.next()?.trim(), fields.next()))
        })
        .find(|(found, _, _)| *found == name)
        .map(|(_, id, label)| ContainerFacts {
            id: id.to_string(),
            cli_managed: label.map(str::trim) == Some(label_value),
        }))
}

/// Whether a container with exactly this name exists, running or stopped.
pub async fn container_exists(name: &str) -> Result<bool> {
    Ok(container_facts(name).await?.is_some())
}

/// Whether these facts describe a container the Curie CLI booted. A container
/// left by a pre-label release reads as false, so this can inform a warning but
/// must never gate a removal (#747).
pub fn is_cli_managed(facts: Option<&ContainerFacts>) -> bool {
    facts.is_some_and(|f| f.cli_managed)
}

/// What to do about the target container name before booting (#747).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NamePlan {
    /// The name is free; boot straight away.
    Proceed,
    /// The name is taken and `--replace` was passed; remove the leftover first.
    Replace,
}

/// Which verb hit the conflict, and therefore which remedies are real.
///
/// `skill eval`'s per-model sweep boots its own `curie-eval-sweep-<i>`
/// containers and accepts none of `--replace`, `--name` or `--port`, so it must
/// not be offered them (#747).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConflictContext {
    SkillUp,
    EvalSweep,
}

/// Resolve the name conflict, or produce the operator-facing error text.
///
/// Pure so the remedy wording (#747) is testable without a Docker daemon. The
/// error must be what the user sees instead of docker's raw exit-125 conflict,
/// and every remedy it names must exist on the verb that hit the conflict.
/// `port` is the host port the boot wanted, and `None` for a container that
/// publishes none (the local-model sidecar): `--port` is not the relevant knob
/// there, so the clause naming it is dropped rather than misdirecting.
pub fn plan_container_name(
    name: &str,
    port: Option<u16>,
    exists: bool,
    replace: bool,
    context: ConflictContext,
) -> std::result::Result<NamePlan, String> {
    match (exists, replace) {
        (false, _) => Ok(NamePlan::Proceed),
        (true, true) => Ok(NamePlan::Replace),
        (true, false) => Err(match context {
            ConflictContext::SkillUp => format!(
                "container name conflict: '{name}' already exists, likely a leftover runner from an earlier session; \
re-run with --replace to remove it and boot fresh, \
or remove it with 'curie skill down --name {name}', \
or boot this bundle beside it with a different --name{}",
                match port {
                    Some(port) => format!(" and --port (this run wanted port {port})"),
                    None => String::new(),
                }
            ),
            // No --replace here on purpose: a concurrent sweep's container must
            // not be force-removed out from under it.
            ConflictContext::EvalSweep => format!(
                "container name conflict: '{name}' already exists, likely a leftover from an interrupted model sweep{}; \
remove it with 'curie skill down --name {name}' and re-run the sweep",
                match port {
                    Some(port) => format!(" (it was to serve port {port})"),
                    None => String::new(),
                }
            ),
        }),
    }
}

/// Preflight the target container name, removing a leftover when `replace` is
/// set. Shared by `skill up`, its local-model sidecar and the per-model eval
/// runners so all three surface the same actionable error rather than docker's
/// raw conflict (#747). Reports the replacement itself, so no caller has to.
pub async fn ensure_container_name_free(
    name: &str,
    port: Option<u16>,
    replace: bool,
    context: ConflictContext,
) -> Result<()> {
    let exists = container_exists(name).await?;
    match plan_container_name(name, port, exists, replace, context).map_err(crate::exit::usage)? {
        NamePlan::Proceed => Ok(()),
        NamePlan::Replace => {
            remove_container(name)
                .await
                .with_context(|| format!("removing existing container '{name}' for --replace"))?;
            crate::ui::ui().note(&format!(
                "removed pre-existing container '{name}' (--replace)"
            ));
            Ok(())
        }
    }
}

/// Whether a docker failure is the name conflict docker reports (its exit 125)
/// when a container of that name already exists.
///
/// Pure so the lost-race mapping (#747) is testable without racing a real
/// daemon. Matched on docker's stable phrasing: `Conflict. The container name
/// "/x" is already in use by container "..."`.
pub fn is_name_conflict_error(message: &str) -> bool {
    let lowered = message.to_ascii_lowercase();
    lowered.contains("already in use by container")
        || (lowered.contains("conflict") && lowered.contains("container name"))
}

/// Map a `docker run` failure that lost the name-conflict race onto the same
/// actionable error the preflight produces (#747).
///
/// The probe and the run are separate operations, so a container created in
/// between still yields docker's raw exit-125 text without this. Anything that
/// is not a name conflict passes through untouched.
pub fn map_name_conflict(
    err: anyhow::Error,
    name: &str,
    port: Option<u16>,
    context: ConflictContext,
) -> anyhow::Error {
    // The whole chain, not just the outermost context: the docker text is the
    // root cause under a `starting runner container`-style wrapper.
    if !is_name_conflict_error(&format!("{err:#}")) {
        return err;
    }
    // An existing container without --replace is unconditionally a conflict, so
    // there is no plan to fall through to here.
    crate::exit::usage(
        plan_container_name(name, port, true, false, context)
            .expect_err("an existing container without --replace is always a conflict"),
    )
}

/// The last log lines of a container, for boot-failure diagnostics.
pub async fn container_logs(name_or_id: &str, tail: u32) -> String {
    let args: Vec<String> = vec![
        "logs".into(),
        "--tail".into(),
        tail.to_string(),
        name_or_id.to_string(),
    ];
    match Command::new("docker").args(&args).output().await {
        Ok(output) => format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        ),
        Err(err) => format!("(could not read container logs: {err})"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SNAPSHOT_VOLUME: &str = "curie-snapshot-acme-test";

    #[test]
    fn count_removed_counts_actual_rm_output_not_the_candidate_set() {
        // `docker rm -f` echoes one removed id per line; that is the truthful
        // count. A container that vanished before rm simply is not echoed (#551).
        assert_eq!(count_removed("abc123\ndef456\n"), 2);
        // Trailing/blank lines and surrounding whitespace do not inflate it.
        assert_eq!(count_removed("  abc123  \n\n"), 1);
        // Nothing removed -> zero, not a phantom "removed 1".
        assert_eq!(count_removed(""), 0);
        assert_eq!(count_removed("\n   \n"), 0);
    }

    #[test]
    fn reap_report_cases() {
        enum ErrExp {
            None,
            Exact(&'static str),
            Contains(&'static str),
        }
        struct Case {
            name: &'static str,
            rm_stdout: &'static str,
            rm_error: Option<&'static str>,
            relist: &'static [&'static str],
            removed: usize,
            still_present: &'static [&'static str],
            error: ErrExp,
        }
        let cases = [
            // Both candidates removed, re-list empty: a clean teardown, no error.
            Case {
                name: "clean_when_nothing_remains",
                rm_stdout: "abc123\ndef456\n",
                rm_error: None,
                relist: &[],
                removed: 2,
                still_present: &[],
                error: ErrExp::None,
            },
            // rm exited nonzero and a container is still present: NOT a clean
            // teardown. The count reflects what was confirmed gone; the leftover and
            // the docker error are surfaced so `local down` cannot report success.
            Case {
                name: "discloses_a_partial_failure",
                rm_stdout: "abc123\n",
                rm_error: Some("docker rm -f exited 1: permission denied"),
                relist: &["def456"],
                removed: 1,
                still_present: &["def456"],
                error: ErrExp::Exact("docker rm -f exited 1: permission denied"),
            },
            // `docker rm -f` exited nonzero because a candidate vanished between the
            // list and the remove ("No such container"), but the re-list is empty:
            // nothing is actually left, so the teardown is clean despite the nonzero.
            Case {
                name: "treats_a_raced_away_container_as_clean",
                rm_stdout: "abc123\n",
                rm_error: Some("docker rm -f exited 1: No such container: def456"),
                relist: &[],
                removed: 1,
                still_present: &[],
                error: ErrExp::None,
            },
            // A container remains but `rm` reported success (e.g. it was recreated by
            // a restart policy): still disclosed with a generated message.
            Case {
                name: "flags_leftovers_even_without_an_rm_error",
                rm_stdout: "abc123\n",
                rm_error: None,
                relist: &["ghi789"],
                removed: 1,
                still_present: &["ghi789"],
                error: ErrExp::Contains("still running"),
            },
        ];
        for c in cases {
            let r = reap_report(
                c.rm_stdout,
                c.rm_error.map(String::from),
                c.relist.iter().map(|s| s.to_string()).collect(),
            );
            assert_eq!(r.removed, c.removed, "{}", c.name);
            assert_eq!(r.still_present, c.still_present, "{}", c.name);
            match c.error {
                ErrExp::None => assert_eq!(r.error, None, "{}", c.name),
                ErrExp::Exact(e) => assert_eq!(r.error.as_deref(), Some(e), "{}", c.name),
                ErrExp::Contains(e) => {
                    let err = r.error.unwrap_or_default();
                    assert!(err.contains(e), "{}: {err}", c.name);
                }
            }
        }
    }

    fn spec() -> StartSpec {
        StartSpec {
            image: "curie-runner".into(),
            container_name: "curie-runner-local".into(),
            host_port: 7245,
            plugin_dir: PathBuf::from("/tmp/deal-desk"),
            session_id: "local-1".into(),
            sandbox_id: "local".into(),
            budget_json: r#"{"max_output_tokens_per_run":100000,"max_usd_per_day":5.0}"#.into(),
            fake_model: true,
            network: Some("curie_default".into()),
            otel_endpoint: Some("http://otel-collector:4318".into()),
            model_base_url: None,
            model: None,
            passthrough_env: vec!["CURIE_TEST_ENV_THAT_DOES_NOT_EXIST".into()],
            docker_env: vec![],
        }
    }

    #[test]
    fn snapshot_volume_requires_both_exact_ownership_labels() {
        assert!(snapshot_volume_owned("curie-cli skill-snapshot"));
        for labels in [
            "",
            "curie-cli",
            "skill-snapshot",
            "foreign-cli skill-snapshot",
            "curie-cli foreign-component",
            "curie-cli skill-snapshot-extra",
        ] {
            assert!(
                !snapshot_volume_owned(labels),
                "foreign or incomplete ownership must refuse volume removal: {labels:?}"
            );
        }
    }

    #[test]
    fn session_snapshot_volume_discovery_filters_the_exact_owner() {
        for owner in [
            "acme-runner:session-one",
            "acme-runner:session-one-neighbor",
        ] {
            assert_eq!(
                session_snapshot_volumes_args(owner),
                vec![
                    "volume".to_string(),
                    "ls".to_string(),
                    "-q".to_string(),
                    "--filter".to_string(),
                    "label=curietech.ai/managed-by=curie-cli".to_string(),
                    "--filter".to_string(),
                    "label=curietech.ai/component=skill-snapshot".to_string(),
                    "--filter".to_string(),
                    format!("label=curietech.ai/snapshot-owner={owner}"),
                ],
                "discovery must exclude unrelated volumes and neighboring sessions"
            );
        }
    }

    #[tokio::test]
    async fn published_host_does_not_infer_an_address_from_the_docker_host_scheme() {
        let _guard = crate::PROCESS_ENV_LOCK.lock().await;
        let original = std::env::var_os("DOCKER_HOST");
        let original_published = std::env::var_os("DOCKER_PUBLISHED_HOST");
        std::env::remove_var("DOCKER_PUBLISHED_HOST");
        let schemes = [
            "ssh://docker.example.com",
            "tcp://docker.example.com:2376",
            "unix:///var/run/docker.sock",
        ];
        let mut results = Vec::new();
        for docker_host in schemes {
            std::env::set_var("DOCKER_HOST", docker_host);
            results.push((docker_host, published_host_setting()));
        }
        match original {
            Some(value) => std::env::set_var("DOCKER_HOST", value),
            None => std::env::remove_var("DOCKER_HOST"),
        }
        match original_published {
            Some(value) => std::env::set_var("DOCKER_PUBLISHED_HOST", value),
            None => std::env::remove_var("DOCKER_PUBLISHED_HOST"),
        }
        for (docker_host, result) in results {
            assert_eq!(
                result.expect("a transport without a published host uses the default address"),
                None,
                "DOCKER_HOST={docker_host} must not select the published address"
            );
        }
    }

    #[tokio::test]
    async fn published_host_setting_accepts_absence_hostnames_and_ip_addresses() {
        let _guard = crate::PROCESS_ENV_LOCK.lock().await;
        let original = std::env::var_os("DOCKER_PUBLISHED_HOST");
        std::env::remove_var("DOCKER_PUBLISHED_HOST");
        let absent = published_host_setting();
        let hosts = [
            "localhost",
            "docker.example.com",
            "192.0.2.10",
            "2001:db8::10",
            "[2001:db8::10]",
        ];
        let mut results = Vec::new();
        for host in hosts {
            std::env::set_var("DOCKER_PUBLISHED_HOST", host);
            results.push((host, published_host_setting()));
        }
        match original {
            Some(value) => std::env::set_var("DOCKER_PUBLISHED_HOST", value),
            None => std::env::remove_var("DOCKER_PUBLISHED_HOST"),
        }

        assert_eq!(absent.expect("an absent setting selects local mode"), None);
        for (host, result) in results {
            assert_eq!(
                result.expect("a hostname or IP address must be accepted"),
                Some(host.to_string()),
                "{host}"
            );
        }
    }

    #[tokio::test]
    async fn published_host_setting_rejects_invalid_addresses_as_usage_errors() {
        let _guard = crate::PROCESS_ENV_LOCK.lock().await;
        let original = std::env::var_os("DOCKER_PUBLISHED_HOST");
        let hosts = [
            "",
            " ",
            "docker.example.com ",
            "http://docker.example.com",
            "ssh://docker.example.com",
            "docker.example.com/plugin",
            "docker.example.com:2376",
            "[2001:db8::10]:2376",
            "user@docker.example.com",
            "docker.example.com?query=1",
            "docker.example.com#fragment",
        ];
        let mut results = Vec::new();
        for host in hosts {
            std::env::set_var("DOCKER_PUBLISHED_HOST", host);
            results.push((host, published_host_setting()));
        }
        match original {
            Some(value) => std::env::set_var("DOCKER_PUBLISHED_HOST", value),
            None => std::env::remove_var("DOCKER_PUBLISHED_HOST"),
        }

        for (host, result) in results {
            let err = result.expect_err("invalid addresses must fail before Docker startup");
            assert_eq!(
                crate::exit::classify(&err).0,
                crate::exit::ExitClass::Usage,
                "{host:?}"
            );
            assert!(
                err.to_string().contains("DOCKER_PUBLISHED_HOST"),
                "the usage error must identify the setting: {err}"
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn published_host_setting_rejects_non_unicode_as_a_usage_error() {
        use std::os::unix::ffi::OsStringExt;

        let _guard = crate::PROCESS_ENV_LOCK.lock().await;
        let original = std::env::var_os("DOCKER_PUBLISHED_HOST");
        std::env::set_var(
            "DOCKER_PUBLISHED_HOST",
            std::ffi::OsString::from_vec(b"docker.\xff".to_vec()),
        );
        let result = published_host_setting();
        match original {
            Some(value) => std::env::set_var("DOCKER_PUBLISHED_HOST", value),
            None => std::env::remove_var("DOCKER_PUBLISHED_HOST"),
        }

        let err = result.expect_err("a non-Unicode setting must not select local mode");
        assert_eq!(crate::exit::classify(&err).0, crate::exit::ExitClass::Usage);
        assert!(err.to_string().contains("DOCKER_PUBLISHED_HOST"));
    }

    #[test]
    fn published_host_defaults_to_localhost_and_preserves_an_explicit_host() {
        assert_eq!(published_host(None), "localhost");
        for host in [
            "docker.example.com",
            "localhost",
            "192.0.2.10",
            "2001:db8::10",
        ] {
            assert_eq!(published_host(Some(host)), host);
        }
    }

    #[test]
    fn published_endpoint_uses_the_selected_host_and_brackets_ipv6() {
        let cases = [
            (None, "http://localhost:7245"),
            (Some("docker.example.com"), "http://docker.example.com:7245"),
            (Some("192.0.2.10"), "http://192.0.2.10:7245"),
            (Some("2001:db8::10"), "http://[2001:db8::10]:7245"),
            (Some("[2001:db8::10]"), "http://[2001:db8::10]:7245"),
        ];
        for (published, expected) in cases {
            let endpoint = published_endpoint(published, 7245);
            assert_eq!(endpoint, expected);
            let url = reqwest::Url::parse(&endpoint).expect("a published endpoint must be a URL");
            assert_eq!(url.port(), Some(7245));
        }
    }

    #[test]
    fn runner_args_mount_only_the_readonly_snapshot_volume() {
        let snapshot = format!("/tmp/acme-bot/.curie/snapshots/{}", "b".repeat(64));
        let runner = StartSpec {
            plugin_dir: PathBuf::from(&snapshot),
            ..spec()
        };
        let volume = "curie-snapshot-acme-runner";
        let args = runner.run_args(volume);
        let mounts: Vec<&str> = args
            .windows(2)
            .filter(|pair| pair[0] == "-v")
            .map(|pair| pair[1].as_str())
            .collect();

        assert_eq!(mounts, vec!["curie-snapshot-acme-runner:/plugin:ro"]);
        assert!(
            !args.iter().any(|arg| arg.contains(&snapshot)),
            "the client's snapshot path must not reach a remote daemon: {args:?}"
        );
        assert_eq!(args.last().map(String::as_str), Some("curie-runner"));
        assert!(args
            .windows(2)
            .any(|pair| { pair == ["--label", &format!("{SNAPSHOT_VOLUME_LABEL}={volume}")] }));
    }

    #[test]
    fn check_args_mount_only_the_readonly_snapshot_volume() {
        let snapshot = format!("/tmp/acme-bot/.curie/snapshots/{}", "b".repeat(64));
        let check = CheckSpec {
            image: "curie-runner".into(),
            plugin_dir: snapshot.clone(),
            timeout_s: 30,
        };
        let args = check.run_args("curie-snapshot-acme-check");
        let mounts: Vec<&str> = args
            .windows(2)
            .filter(|pair| pair[0] == "-v")
            .map(|pair| pair[1].as_str())
            .collect();

        assert_eq!(mounts, vec!["curie-snapshot-acme-check:/plugin:ro"]);
        assert!(
            !args.iter().any(|arg| arg.contains(&snapshot)),
            "the client's snapshot path must not reach a remote daemon: {args:?}"
        );
        assert!(args.windows(2).any(|pair| pair == ["--network", "none"]));
        assert!(args.windows(2).any(|pair| {
            pair == [
                "--label",
                "curietech.ai/snapshot-volume=curie-snapshot-acme-check",
            ]
        }));
    }

    #[test]
    fn ollama_run_args_mount_the_model_cache_volume() {
        let args = ollama_run_args("curie-ollama", "curie-net", "ollama/ollama:0.24.0");
        let joined = args.join(" ");
        assert!(joined.starts_with("run -d --name curie-ollama --network curie-net"));
        assert!(joined.contains("-v curie-ollama-data:/root/.ollama"));
        assert_eq!(args.last().unwrap(), "ollama/ollama:0.24.0");
        assert_eq!(ollama_volume("curie-ollama"), "curie-ollama-data");
    }

    // ADR 0093. The manifest path IS the "is this model already pulled" test, so
    // getting the naming wrong would report a cached model as missing (a false
    // refusal) or a missing one as cached (the implicit download this closes).
    // Verified against a real volume: qwen3:4b lives at
    // models/manifests/registry.ollama.ai/library/qwen3/4b.
    // #1254. The preflight exists to stop an implicit multi-GB download, and a
    // reference with shell metacharacters defeated it: `missing; true #` ended the
    // probe's `test -e` early and left a `true`, so the probe exited 0, the guard
    // reported the model present, and `compose up` performed the download.
    //
    // #1363. Every character in `..` is on the allowlist, so the #1254 grammar
    // waved it through -- but `..` is a path OPERATOR, not a name, and the probe's
    // `test -e` resolves it against the real filesystem. That let any existing
    // path answer "the model is already pulled" and skip the disclosure ADR-0093
    // calls the ONLY place the download is named before it would be spent.
    //
    // A segment made only of punctuation is never a model name, and each spelling
    // of it is another way to reach the same escape. The rule is positive -- a
    // name has to contain a letter or a digit -- so it holds for spellings nobody
    // has thought of yet, which a denylist of `.`/`..` would not.
    #[test]
    fn invalid_model_refs_are_rejected() {
        let cases: &[(&str, &[&str])] = &[
            (
                "shell_metacharacters",
                &[
                    "missing; true #",     // the reported payload, verbatim
                    "$(touch /tmp/pwned)", // command substitution
                    "`id`",                // the backtick spelling of the same
                    "a && b",
                    "a | b",
                    "a > /tmp/x",
                    "a\nb",
                    "a b", // a bare space is not a reference either
                    "'quoted'",
                    "a\\b",
                ],
            ),
            (
                "empty_refs_and_segments",
                &["", ":", "qwen3:", "/qwen3", "a//b:1"],
            ),
            (
                "path_operator_segments",
                &[
                    "../../../../etc:hostname", // the reported payload, verbatim
                    "..:..",                    // both halves, the minimal spelling
                    "x/../../../../../etc:passwd",
                    "..",          // a bare traversal with the implicit `latest` tag
                    "qwen3:..",    // only the tag is an operator
                    "../qwen3:4b", // only a leading name segment is
                    ".",           // `.` resolves to the parent dir, which also exists
                    "qwen3:.",
                ],
            ),
            (
                "no_letter_or_digit_segment",
                &["...", "-", "_", "._-", "qwen3:...", "a/-/b:1"],
            ),
        ];
        for (name, payloads) in cases {
            for payload in *payloads {
                assert!(
                    validate_model_ref(payload).is_err(),
                    "{name}: must reject {payload:?}"
                );
            }
        }
    }

    // The refusal has to be readable: an operator who typed something odd needs to
    // know which character and what the grammar is, not just that it failed.
    #[test]
    fn the_rejection_names_the_offending_character_and_the_grammar() {
        let err = validate_model_ref("missing; true #")
            .unwrap_err()
            .to_string();
        assert!(err.contains("missing; true #"), "{err}");
        assert!(
            err.contains(';'),
            "the offending character must be named: {err}"
        );
        assert!(
            err.contains("qwen3:4b"),
            "the grammar needs an example: {err}"
        );
    }

    // The allowlist must not be so tight it rejects references Ollama accepts --
    // a validator that refuses real input is its own outage.
    #[test]
    fn every_shape_ollama_accepts_still_validates() {
        for good in [
            "qwen3",
            "qwen3:4b",
            "qwen3-coder:30b",
            "deepseek-v4-flash-0731",
            "myorg/mymodel:v1",
            "hf.co/org/repo:q4",
            "localhost:5000/org/repo",
            "localhost:5000/org/repo:v2",
            "a_b.c-d:e_f.g-h",
        ] {
            assert!(validate_model_ref(good).is_ok(), "must accept {good:?}");
        }
    }

    // The refusal has to tell the operator WHICH segment and WHY, or they will
    // retype the same thing. A traversal is not a typo they can see.
    #[test]
    fn the_traversal_rejection_names_the_segment_and_the_reason() {
        let err = validate_model_ref("../../../../etc:hostname")
            .unwrap_err()
            .to_string();
        assert!(err.contains("../../../../etc:hostname"), "{err}");
        assert!(
            err.contains("letter") || err.contains("digit"),
            "the rule the segment broke must be stated: {err}"
        );
    }

    // The containment check is the structural half, and it is checked on the
    // COMPOSED path, so it holds for any spelling the grammar might still admit.
    #[test]
    fn a_composed_manifest_path_that_escapes_is_not_contained() {
        for escaping in [
            "models/manifests/../../../../etc/hostname",
            "models/manifests/registry.ollama.ai/library/../..", // lands ON the prefix
            "models/manifests",                                  // the prefix itself
            "models/manifests/",
            "etc/hostname",
        ] {
            assert!(
                !manifest_path_is_contained(escaping),
                "must not accept {escaping:?}"
            );
        }
        for real in [
            "models/manifests/registry.ollama.ai/library/qwen3/4b",
            "models/manifests/localhost:5000/org/repo/latest",
        ] {
            assert!(manifest_path_is_contained(real), "must accept {real:?}");
        }
    }

    // `models/manifests` itself exists in any seeded volume, so a payload that
    // merely climbs back TO the prefix still answers `test -e` with 0. Landing on
    // the prefix has to count as an escape, not as containment.
    #[test]
    fn climbing_back_to_the_prefix_does_not_count_as_contained() {
        // This is exactly what `--local-model '..:..'` composes.
        let path = model_manifest_path("..:..");
        assert_eq!(path, "models/manifests/registry.ollama.ai/library/../..");
        assert!(!manifest_path_is_contained(&path));
    }

    // The probe boundary refuses too, not just the argument boundary. #1332's own
    // doc comment claimed the hole was "closed by construction rather than by the
    // validator agreeing to be perfect", and #1363 was the validator not being
    // perfect -- so the guarantee has to hold for a caller that never validated.
    #[test]
    fn the_probe_refuses_to_build_argv_for_a_path_that_escapes() {
        let err = model_probe_args("vol", "img", "../../../../etc:hostname")
            .expect_err("an escaping ref must not produce probe argv")
            .to_string();
        assert!(err.contains("models/manifests"), "{err}");
    }

    // The structural half of the fix, independent of the validator: the probe
    // passes the path as a POSITIONAL ARGUMENT, so even a caller that skipped
    // validation cannot get the payload reparsed as shell code.
    #[test]
    fn the_probe_passes_the_path_as_an_argument_not_as_command_text() {
        // The #1254 payload carried all the way into the argv the probe would run.
        let args = model_probe_args("vol", "img", "missing; true #")
            .expect("this payload is inert, not a traversal; containment is a separate test");
        let command = &args[args.len() - 3];
        let path = args.last().expect("the path is the final argument");

        assert_eq!(command, r#"test -e "$1""#, "the command must reference $1");
        assert!(
            !command.contains("missing"),
            "the payload must never reach the command string: {command}"
        );
        assert!(
            path.contains("missing; true #"),
            "the payload belongs in the path argument, verbatim: {path}"
        );
        // Every byte of the payload sits inside ONE argv element, which is what
        // makes it inert: `sh` never reparses a positional parameter as code.
        assert_eq!(args.iter().filter(|a| a.contains("true #")).count(), 1);
    }

    // A colon in a registry host's PORT is not a tag. Splitting on the first
    // colon instead of the last would silently look for a model named after the
    // host, always miss, and refuse a machine that has the model.
    #[test]
    fn model_manifest_path_cases() {
        let cases = [
            (
                "mirrors_ollama_layout",
                "qwen3:4b",
                "models/manifests/registry.ollama.ai/library/qwen3/4b",
            ),
            (
                "mirrors_ollama_layout_hyphenated",
                "qwen3-coder:30b",
                "models/manifests/registry.ollama.ai/library/qwen3-coder/30b",
            ),
            // No tag is `latest`, the same default `ollama pull` applies.
            (
                "untagged_is_latest",
                "qwen3",
                "models/manifests/registry.ollama.ai/library/qwen3/latest",
            ),
            // A namespace displaces `library`, not the registry.
            (
                "namespace_displaces_library",
                "myorg/mymodel:v1",
                "models/manifests/registry.ollama.ai/myorg/mymodel/v1",
            ),
            // Three or more segments carry their own registry host.
            (
                "three_segments_carry_registry_host",
                "hf.co/org/repo:q4",
                "models/manifests/hf.co/org/repo/q4",
            ),
            (
                "host_port_is_not_a_tag_untagged",
                "localhost:5000/org/repo",
                "models/manifests/localhost:5000/org/repo/latest",
            ),
            (
                "host_port_is_not_a_tag_tagged",
                "localhost:5000/org/repo:v2",
                "models/manifests/localhost:5000/org/repo/v2",
            ),
        ];
        for (name, model, expected) in cases {
            assert_eq!(model_manifest_path(model), expected, "{name}");
        }
    }

    // The refusal message is the ONLY place the download is disclosed before it
    // would be spent (ADR 0093), which makes its content load-bearing: each
    // missing asset named separately, the size stated, and a runnable fix. A
    // present asset must NOT be listed, or the operator fetches more than needed.
    #[test]
    fn missing_assets_message_names_only_what_is_missing_and_how_to_get_it() {
        let both = missing_local_model_assets_message(
            "ollama/ollama:0.24.0",
            true,
            "qwen3:4b",
            true,
            "curie local up --local-model qwen3:4b --pull-model",
        );
        assert!(both.contains("does not download them implicitly"), "{both}");
        assert!(both.contains("ollama/ollama:0.24.0"), "{both}");
        assert!(both.contains(OLLAMA_IMAGE_DOWNLOAD_SIZE), "{both}");
        assert!(both.contains("qwen3:4b"), "{both}");
        assert!(
            both.contains("curie local up --local-model qwen3:4b --pull-model"),
            "{both}"
        );

        // Image cached, model not: the image line must be absent so the operator
        // is not told to re-fetch 8.9 GB they already have.
        let model_only = missing_local_model_assets_message(
            "ollama/ollama:0.24.0",
            false,
            "qwen3-coder:30b",
            true,
            "curie local up --local-model qwen3-coder:30b --pull-model",
        );
        assert!(!model_only.contains("docker image"), "{model_only}");
        assert!(
            !model_only.contains(OLLAMA_IMAGE_DOWNLOAD_SIZE),
            "{model_only}"
        );
        assert!(model_only.contains("qwen3-coder:30b"), "{model_only}");

        // And the mirror case: image missing, model already cached.
        let image_only = missing_local_model_assets_message(
            "ollama/ollama:0.24.0",
            true,
            "qwen3:4b",
            false,
            "curie skill up --local-model qwen3:4b --pull-model --name demo",
        );
        assert!(image_only.contains("docker image"), "{image_only}");
        assert!(
            !image_only.contains("size depends on the model"),
            "{image_only}"
        );
    }

    // The remediation must be a `curie` command. CLAUDE.md's single-surface rule
    // forbids sending an operator to a raw docker invocation, and this message is
    // the most tempting place in the codebase to break it.
    #[test]
    fn missing_assets_message_never_hands_out_a_raw_docker_command() {
        let msg = missing_local_model_assets_message(
            "ollama/ollama:0.24.0",
            true,
            "qwen3:4b",
            true,
            "curie local up --local-model qwen3:4b --pull-model",
        );
        let fix = msg
            .lines()
            .find(|l| l.trim_start().starts_with("curie ") || l.trim_start().starts_with("docker "))
            .expect("the message must offer a runnable fix");
        assert!(
            fix.trim_start().starts_with("curie "),
            "the fix must be a curie command, got: {fix}"
        );
        assert!(!msg.contains("docker pull"), "{msg}");
        assert!(!msg.contains("docker run"), "{msg}");
    }

    // The prose satisfies a human; an agent branches on the ADR-0021 `fix`
    // field, which a bare `bail!` leaves null (#1261). Asserting on Some(fix)
    // is what arms this test: reverting this guard's body to
    // `bail!(missing_local_model_assets_message(...))` makes `classify` return
    // (Failure, None) and the `expect` below fails.
    #[test]
    fn the_missing_assets_refusal_carries_the_fetch_command_as_its_fix() {
        let hint = "curie local up --local-model qwen3:4b --pull-model";
        let err =
            refuse_missing_local_model_assets("ollama/ollama:0.24.0", true, "qwen3:4b", true, hint)
                .unwrap_err();
        let (class, fix) = crate::exit::classify(&err);
        // Exit 1, not 2: the argv was well-formed and re-running it after the
        // fetch succeeds, which exit 2 would deny.
        assert_eq!(class, crate::exit::ExitClass::Failure);
        let fix = fix.expect("the refusal must carry a fix, not a null one");
        assert!(fix.contains(hint), "the fix must be runnable: {fix}");
        // Separate from the prose: dumping the whole message into `fix` would
        // also contain the hint, so pin that the lead-in is NOT in there.
        assert!(
            !fix.contains("local model assets are not on this machine"),
            "the fix must be the command alone, not the prose: {fix}"
        );

        let json = crate::exit::error_json(&err);
        assert!(
            json["fix"] != serde_json::Value::Null,
            "the rendered payload must not have a null fix: {json}"
        );
        assert!(
            json["error"]
                .as_str()
                .expect("error is a string")
                .contains("does not download them implicitly"),
            "the prose still rides the error field: {json}"
        );

        // Positive control: an always-Err guard would also pass every
        // assertion above, so pin that the guard refuses ONLY when something
        // is actually missing.
        assert!(refuse_missing_local_model_assets(
            "ollama/ollama:0.24.0",
            false,
            "qwen3:4b",
            false,
            hint,
        )
        .is_ok());
    }

    #[test]
    fn ollama_run_args_label_the_sidecar_as_cli_managed() {
        // The sidecar is CLI-booted and removable by name, so it must be
        // identifiable as ours (#747) or `skill down --name <bundle>-ollama`
        // warns about a container this feature itself created.
        let joined = ollama_run_args("curie-ollama", "curie-net", "ollama/ollama:0.24.0").join(" ");
        assert!(
            joined.contains("--label curietech.ai/managed-by=curie-cli"),
            "{joined}"
        );
        // Still outside the worker substrate's reap set.
        assert!(!joined.contains(SANDBOX_LABEL), "{joined}");
    }

    #[test]
    fn run_args_carry_the_aci_boot_env() {
        let args = spec().run_args(SNAPSHOT_VOLUME);
        let joined = args.join(" ");
        assert!(joined.starts_with("run -d --name curie-runner-local -p 7245:8080"));
        assert!(joined.contains(&format!("-v {SNAPSHOT_VOLUME}:/plugin:ro")));
        assert!(joined.contains("-e CURIE_PLUGIN_DIR=/plugin"));
        assert!(joined.contains("-e CURIE_SESSION_ID=local-1"));
        assert!(joined.contains("-e CURIE_SANDBOX_ID=local"));
        assert!(joined.contains(
            "-e CURIE_BUDGET={\"max_output_tokens_per_run\":100000,\"max_usd_per_day\":5.0}"
        ));
        assert!(joined.contains("-e CURIE_FAKE_MODEL=1"));
        assert!(joined.contains("--network curie_default"));
        assert!(joined.contains("-e OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4318"));
        assert_eq!(args.last().unwrap(), "curie-runner");
    }

    #[test]
    fn run_args_mount_the_volume_without_exposing_the_client_snapshot_path() {
        let snapshot = format!("/tmp/deal-desk/.curie/snapshots/{}", "b".repeat(64));
        let args = StartSpec {
            plugin_dir: PathBuf::from(&snapshot),
            ..spec()
        }
        .run_args(SNAPSHOT_VOLUME);

        let mounts: Vec<String> = args
            .windows(2)
            .filter(|pair| pair[0] == "-v")
            .map(|pair| pair[1].clone())
            .collect();
        assert_eq!(
            mounts,
            vec![format!("{SNAPSHOT_VOLUME}:/plugin:ro")],
            "the only bundle mount must be the snapshot: {args:?}"
        );
        assert!(
            !args.iter().any(|arg| arg.contains(&snapshot)),
            "the client snapshot path must never reach the daemon: {args:?}"
        );
    }

    #[test]
    fn run_args_apply_container_hardening() {
        // Every local runner boots hardened (#631): read-only rootfs with tmpfs
        // for /tmp and HOME, all caps dropped, and no privilege escalation.
        let joined = spec().run_args(SNAPSHOT_VOLUME).join(" ");
        assert!(joined.contains("--read-only"), "{joined}");
        assert!(joined.contains("--tmpfs /tmp:rw,mode=1777"), "{joined}");
        assert!(
            joined.contains("--tmpfs /home/runner:rw,mode=1777"),
            "{joined}"
        );
        assert!(joined.contains("--cap-drop ALL"), "{joined}");
        assert!(
            joined.contains("--security-opt no-new-privileges"),
            "{joined}"
        );
        // The default seccomp profile is left active -- never disabled.
        assert!(!joined.contains("seccomp=unconfined"), "{joined}");
    }

    #[test]
    fn run_args_label_the_container_as_cli_managed() {
        // CLI-booted runners are identifiable as ours (#747)...
        let joined = spec().run_args(SNAPSHOT_VOLUME).join(" ");
        assert!(
            joined.contains("--label curietech.ai/managed-by=curie-cli"),
            "{joined}"
        );
        assert!(
            joined.contains("--label curietech.ai/component=runner"),
            "{joined}"
        );
        // ...without joining the worker substrate's reap set, which `local down`
        // clears by SANDBOX_LABEL.
        assert!(!joined.contains(SANDBOX_LABEL), "{joined}");
    }

    #[test]
    fn plan_container_name_cases() {
        // (name, exists, replace, expected)
        let cases = [
            ("proceeds_when_free", false, false, NamePlan::Proceed),
            (
                "proceeds_when_free_even_with_replace",
                false,
                true,
                NamePlan::Proceed,
            ),
            ("replaces_only_when_asked", true, true, NamePlan::Replace),
        ];
        for (name, exists, replace, expected) in cases {
            assert_eq!(
                plan_container_name(
                    "curie-runner-local",
                    Some(7245),
                    exists,
                    replace,
                    ConflictContext::SkillUp
                ),
                Ok(expected),
                "{name}"
            );
        }
    }

    #[test]
    fn name_conflict_names_the_container_and_every_remedy() {
        // The operator must never meet docker's raw exit-125 conflict here
        // (#747): the error names the container and all three ways out.
        let err = plan_container_name(
            "curie-runner-local",
            Some(7245),
            true,
            false,
            ConflictContext::SkillUp,
        )
        .expect_err("an existing container without --replace must fail");
        assert!(err.contains("curie-runner-local"), "{err}");
        assert!(err.contains("--replace"), "{err}");
        assert!(
            err.contains("curie skill down --name curie-runner-local"),
            "{err}"
        );
        assert!(err.contains("--name"), "{err}");
        assert!(err.contains("--port"), "{err}");
        assert!(err.contains("7245"), "{err}");
        // Docker's own wording never reaches the user.
        assert!(!err.contains("125"), "{err}");
        assert!(!err.contains("already in use"), "{err}");
    }

    #[test]
    fn name_conflict_covers_the_eval_sweep_containers_too() {
        // Sibling-path parity (#747), but only with remedies `skill eval`
        // actually has: it accepts no --replace, no --name and no --port, so
        // offering them would send the operator down a dead end.
        let err = plan_container_name(
            "curie-eval-sweep-0",
            Some(7345),
            true,
            false,
            ConflictContext::EvalSweep,
        )
        .expect_err("an existing container without --replace must fail");
        assert!(err.contains("curie-eval-sweep-0"), "{err}");
        assert!(err.contains("7345"), "{err}");
        assert!(
            err.contains("curie skill down --name curie-eval-sweep-0"),
            "{err}"
        );
        assert!(!err.contains("--replace"), "{err}");
        assert!(!err.contains("--port"), "{err}");
        assert!(!err.contains("125"), "{err}");
    }

    #[test]
    fn a_container_with_no_host_port_is_not_offered_the_port_knob() {
        // The local-model sidecar publishes no host port, so `--port` is not the
        // knob that moves it out of the way; naming it would misdirect (#747).
        let err = plan_container_name(
            "curie-runner-local-ollama",
            None,
            true,
            false,
            ConflictContext::SkillUp,
        )
        .expect_err("an existing container without --replace must fail");
        assert!(err.contains("curie-runner-local-ollama"), "{err}");
        assert!(err.contains("--replace"), "{err}");
        assert!(
            err.contains("curie skill down --name curie-runner-local-ollama"),
            "{err}"
        );
        // No port clause at all, not just no `--port` flag.
        assert!(!err.contains("port"), "{err}");
    }

    #[test]
    fn a_lost_name_conflict_race_maps_onto_the_same_actionable_error() {
        // The probe and `docker run` are separate operations, so a container
        // created in between yields docker's raw exit-125 text. That is the exact
        // surface this change removes, so the race must land on the same message
        // (#747).
        let raw = anyhow::anyhow!(
            "docker run failed (exit status: 125): docker: Error response from daemon: Conflict. \
The container name \"/curie-runner-local\" is already in use by container \"9f2c\"."
        );
        assert!(is_name_conflict_error(&raw.to_string()));
        let mapped = map_name_conflict(
            raw.context("starting runner container"),
            "curie-runner-local",
            Some(7245),
            ConflictContext::SkillUp,
        );
        let text = format!("{mapped:#}");
        assert!(text.contains("--replace"), "{text}");
        assert!(
            text.contains("curie skill down --name curie-runner-local"),
            "{text}"
        );
        assert!(!text.contains("125"), "{text}");
        assert!(!text.contains("already in use"), "{text}");
    }

    #[test]
    fn a_failure_that_is_not_a_name_conflict_passes_through_untouched() {
        // Only the conflict is rewritten; every other docker failure keeps its
        // own diagnosis rather than being mislabeled as a leftover container.
        let raw = anyhow::anyhow!(
            "docker run failed (exit status: 125): docker: Error response from daemon: \
driver failed programming external connectivity: port is already allocated."
        );
        assert!(!is_name_conflict_error(&raw.to_string()));
        let mapped = map_name_conflict(
            raw,
            "curie-runner-local",
            Some(7245),
            ConflictContext::SkillUp,
        );
        let text = format!("{mapped:#}");
        assert!(text.contains("port is already allocated"), "{text}");
        assert!(!text.contains("--replace"), "{text}");
    }

    #[test]
    fn check_run_args_are_isolated_and_hardened() {
        // The offline MCP-load check runs untrusted bundle code, so it stays
        // network-isolated AND carries the same container hardening.
        let spec = CheckSpec {
            image: "curie-runner".into(),
            plugin_dir: "/tmp/deal-desk".into(),
            timeout_s: 30,
        };
        let joined = spec.run_args(SNAPSHOT_VOLUME).join(" ");
        assert!(joined.contains("--network none"), "{joined}");
        assert!(joined.contains("--read-only"), "{joined}");
        assert!(joined.contains("--cap-drop ALL"), "{joined}");
        assert!(
            joined.contains("--security-opt no-new-privileges"),
            "{joined}"
        );
        assert!(
            joined.trim_end().ends_with("curie_runner.check"),
            "{joined}"
        );
    }

    #[test]
    fn unset_passthrough_env_is_not_forwarded_and_real_model_omits_fake_flag() {
        let mut s = spec();
        s.fake_model = false;
        let joined = s.run_args(SNAPSHOT_VOLUME).join(" ");
        assert!(!joined.contains("CURIE_FAKE_MODEL"));
        assert!(!joined.contains("CURIE_TEST_ENV_THAT_DOES_NOT_EXIST"));
    }

    #[test]
    fn docker_env_marks_passthrough_name_without_leaking_value() {
        let mut s = spec();
        s.passthrough_env = vec!["GITHUB_PERSONAL_ACCESS_TOKEN".into()];
        s.docker_env = vec![("GITHUB_PERSONAL_ACCESS_TOKEN".into(), "ghp-secret".into())];
        let joined = s.run_args(SNAPSHOT_VOLUME).join(" ");
        assert!(joined.contains("-e GITHUB_PERSONAL_ACCESS_TOKEN"));
        assert!(!joined.contains("ghp-secret"));
    }

    #[test]
    fn model_env_is_forwarded_only_when_set() {
        // (name, model, model_base_url, needle, present)
        let cases = [
            ("model_unset", None, None, "CURIE_MODEL", false),
            (
                "model_set",
                Some("claude-opus-4-8"),
                None,
                "-e CURIE_MODEL=claude-opus-4-8",
                true,
            ),
            (
                "model_base_url_set",
                None,
                Some("http://x-ollama:11434"),
                "-e ANTHROPIC_BASE_URL=http://x-ollama:11434",
                true,
            ),
            (
                "model_base_url_unset",
                None,
                None,
                "ANTHROPIC_BASE_URL",
                false,
            ),
        ];
        for (name, model, base_url, needle, present) in cases {
            let mut s = spec();
            s.model = model.map(String::from);
            s.model_base_url = base_url.map(String::from);
            let joined = s.run_args(SNAPSHOT_VOLUME).join(" ");
            assert_eq!(joined.contains(needle), present, "{name}: {joined}");
        }
    }

    #[test]
    fn real_model_with_model_base_url_still_omits_fake_flag() {
        let mut s = spec();
        s.fake_model = false;
        s.model_base_url = Some("http://x-ollama:11434".into());
        let joined = s.run_args(SNAPSHOT_VOLUME).join(" ");
        assert!(joined.contains("-e ANTHROPIC_BASE_URL=http://x-ollama:11434"));
        assert!(!joined.contains("CURIE_FAKE_MODEL"));
    }

    const CLAIM_INPUT_VOLUME: &str = "curie-input-acme";

    fn owned_claim_input_labels() -> serde_json::Value {
        serde_json::json!({
            "curietech.ai/managed-by": "curie-sandbox-substrate",
            "curietech.ai/claim": "claim-acme",
            "curietech.ai/claim-attempt": "11111111-1111-4111-8111-111111111111",
            "curietech.ai/component": "claim-bundle",
        })
    }

    struct VolumeDockerGuard {
        path: Option<std::ffi::OsString>,
        log: Option<std::ffi::OsString>,
        labels: Option<std::ffi::OsString>,
        rm_stderr: Option<std::ffi::OsString>,
    }

    impl Drop for VolumeDockerGuard {
        fn drop(&mut self) {
            for (name, previous) in [
                ("PATH", &self.path),
                ("CURIE_TEST_DOCKER_LOG", &self.log),
                ("CURIE_TEST_VOLUME_LABELS", &self.labels),
                ("CURIE_TEST_VOLUME_RM_STDERR", &self.rm_stderr),
            ] {
                match previous {
                    Some(value) => std::env::set_var(name, value),
                    None => std::env::remove_var(name),
                }
            }
        }
    }

    /// Fake `docker` that answers claim-input inspect from the environment and
    /// fails `volume rm` with the configured stderr. Records every argv line.
    fn install_volume_rm_docker(
        tools: &std::path::Path,
        log: &std::path::Path,
    ) -> VolumeDockerGuard {
        let docker = tools.join("docker");
        std::fs::write(
            &docker,
            "#!/bin/sh\n\
             printf '%s\\n' \"$*\" >> \"$CURIE_TEST_DOCKER_LOG\"\n\
             if [ \"$1\" = volume ] && [ \"$2\" = inspect ]; then\n\
               printf '%s\\n' \"$CURIE_TEST_VOLUME_LABELS\"\n\
               exit 0\n\
             fi\n\
             if [ \"$1\" = volume ] && [ \"$2\" = rm ]; then\n\
               printf '%s\\n' \"$CURIE_TEST_VOLUME_RM_STDERR\" >&2\n\
               exit 1\n\
             fi\n\
             printf 'unexpected docker command: %s\\n' \"$*\" >&2\n\
             exit 91\n",
        )
        .expect("write fake docker");
        use std::os::unix::fs::PermissionsExt;
        let mut permissions = std::fs::metadata(&docker)
            .expect("read fake docker metadata")
            .permissions();
        permissions.set_mode(0o755);
        std::fs::set_permissions(&docker, permissions).expect("make fake docker runnable");
        let guard = VolumeDockerGuard {
            path: std::env::var_os("PATH"),
            log: std::env::var_os("CURIE_TEST_DOCKER_LOG"),
            labels: std::env::var_os("CURIE_TEST_VOLUME_LABELS"),
            rm_stderr: std::env::var_os("CURIE_TEST_VOLUME_RM_STDERR"),
        };
        let mut path = vec![tools.to_path_buf()];
        path.extend(std::env::split_paths(
            &std::env::var_os("PATH").unwrap_or_default(),
        ));
        std::env::set_var("PATH", std::env::join_paths(path).expect("join test PATH"));
        std::env::set_var("CURIE_TEST_DOCKER_LOG", log);
        std::env::set_var(
            "CURIE_TEST_VOLUME_LABELS",
            owned_claim_input_labels().to_string(),
        );
        guard
    }

    async fn assert_claim_input_rm(stderr: &str) -> Result<()> {
        let tools = tempfile::tempdir().expect("fake docker directory");
        let log = tempfile::NamedTempFile::new().expect("docker argv log");
        let _guard = install_volume_rm_docker(tools.path(), log.path());
        std::env::set_var("CURIE_TEST_VOLUME_RM_STDERR", stderr);
        let labels = owned_claim_input_labels();
        let owner = ClaimInputOwner::from_labels(&labels).expect("fixture labels are owned");
        let removal = remove_claim_input_volume(CLAIM_INPUT_VOLUME, &owner, None).await;
        let recorded = std::fs::read_to_string(log.path()).expect("read docker argv log");
        assert!(
            recorded.contains(&format!(
                "volume inspect --format {{{{json .Labels}}}} {CLAIM_INPUT_VOLUME}"
            )),
            "inspect must see the volume before rm: {recorded}"
        );
        assert!(
            recorded.contains(&format!("volume rm {CLAIM_INPUT_VOLUME}")),
            "rm must be attempted after a successful inspect: {recorded}"
        );
        removal
    }

    #[tokio::test]
    async fn claim_input_volume_rm_treats_no_such_volume_as_already_removed() {
        let _lock = crate::PROCESS_ENV_LOCK.lock().await;
        assert_claim_input_rm(&format!(
            "Error response from daemon: get {CLAIM_INPUT_VOLUME}: no such volume"
        ))
        .await
        .expect("a volume another cleanup already removed is the desired end state");
    }

    #[tokio::test]
    async fn claim_input_volume_rm_reports_a_volume_that_is_in_use() {
        let _lock = crate::PROCESS_ENV_LOCK.lock().await;
        let err = assert_claim_input_rm(&format!(
            "Error response from daemon: remove {CLAIM_INPUT_VOLUME}: volume is in use"
        ))
        .await
        .expect_err("a volume that is still mounted must stay an error");
        let text = err.to_string();
        assert!(
            text.contains("volume is in use"),
            "busy volume rm must surface: {text}"
        );
    }
}

// ---------------------------------------------------------------------------
// Connector containers (ADR 0113): the skill tier's emitter
// ---------------------------------------------------------------------------

/// The component label every connector container carries, in both the skill
/// start path and the compose overlay. Teardown resolves containers by label,
/// never by a generated file, so a container that is not labeled at creation
/// can never be reaped.
pub const CONNECTOR_COMPONENT_LABEL: &str = "curietech.ai/component=connector";

/// The per-stack label that keeps two concurrent bring-ups apart: the compose
/// project at the local tier, the runner session id at the skill tier.
pub fn connector_project_label(project: &str) -> String {
    format!("curietech.ai/project={project}")
}

/// The agent a connector container belongs to.
///
/// The project label is not enough to name one agent's containers at the local
/// tier: every locally deployed agent shares the single `curie` compose project
/// with the api/worker stack, so reaping by project alone would take out another
/// agent's connectors (and `--remove-orphans` would take out the stack itself).
pub const CONNECTOR_AGENT_LABEL_KEY: &str = "curietech.ai/agent";

/// Which declared connector a container is, as the object name both emitters
/// derive from `(release, agent, connector)`. This is what a redeploy compares
/// against the new desired set.
pub const CONNECTOR_OBJECT_LABEL_KEY: &str = "curietech.ai/connector";

/// The `label=key=value` filter that selects one agent's connector containers.
pub fn connector_agent_label(agent: &str) -> String {
    format!("{CONNECTOR_AGENT_LABEL_KEY}={agent}")
}

/// The identity labels every connector container carries, from ONE definition:
/// the skill tier joins them into `--label key=value`, the compose overlay
/// writes them as map entries. A container that is not labeled at creation can
/// never be reconciled, so the two emitters cannot be allowed to drift.
pub fn connector_identity_labels(agent: &str, object: &str) -> Vec<(String, String)> {
    vec![
        (CONNECTOR_AGENT_LABEL_KEY.to_string(), agent.to_string()),
        (CONNECTOR_OBJECT_LABEL_KEY.to_string(), object.to_string()),
    ]
}

/// One connector container Docker currently reports for an agent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunningConnector {
    pub id: String,
    /// The object name its [`CONNECTOR_OBJECT_LABEL_KEY`] label carries. Empty
    /// for a container an older CLI started without the label.
    pub object: String,
}

/// List THIS agent's connector containers, id and object name.
///
/// Three filters, all of them load-bearing: the component label excludes the
/// runner and the sandbox, the project label excludes another stack, and the
/// agent label excludes another agent deployed into this same compose project.
pub fn agent_connectors_argv(project: &str, agent: &str) -> Vec<String> {
    vec![
        "ps".into(),
        "-a".into(),
        "--filter".into(),
        format!("label={CLI_MANAGED_LABEL}"),
        "--filter".into(),
        format!("label={CONNECTOR_COMPONENT_LABEL}"),
        "--filter".into(),
        format!("label={}", connector_project_label(project)),
        "--filter".into(),
        format!("label={}", connector_agent_label(agent)),
        "--format".into(),
        format!("{{{{.ID}}}}\t{{{{.Label \"{CONNECTOR_OBJECT_LABEL_KEY}\"}}}}"),
    ]
}

/// Parse [`agent_connectors_argv`]'s output.
pub fn parse_agent_connectors(listing: &str) -> Vec<RunningConnector> {
    listing
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(|line| {
            let (id, object) = line.split_once('\t').unwrap_or((line, ""));
            RunningConnector {
                id: id.trim().to_string(),
                object: object.trim().to_string(),
            }
        })
        .collect()
}

/// Which of this agent's running connector containers a redeploy must remove:
/// exactly those the new bundle no longer declares.
///
/// Pure, so the scope decision is testable without a daemon -- and the scope IS
/// the decision. The input is already narrowed to one agent's containers by
/// [`agent_connectors_argv`], so nothing here can reach the main stack or
/// another agent; all this adds is "and it is not in the new desired set". A
/// container carrying no object label (started before the label existed) matches
/// no desired name and is removed, which is correct either way: if the bundle
/// still declares it, the bring-up that follows recreates it labeled.
pub fn connectors_to_reap(
    running: &[RunningConnector],
    desired: &std::collections::BTreeSet<String>,
) -> Vec<String> {
    running
        .iter()
        .filter(|container| !desired.contains(&container.object))
        .map(|container| container.id.clone())
        .collect()
}

/// Reconcile one agent's connector containers against what the bundle now
/// declares, returning what it could not do.
///
/// Best-effort and warning-shaped, the same choice [`run_connector_teardown`]
/// makes: a redeploy that refuses to finish because a leftover container would
/// not die leaves the operator worse off than one that says so and continues.
pub async fn reap_undesired_connectors(
    project: &str,
    agent: &str,
    desired: &std::collections::BTreeSet<String>,
) -> Vec<String> {
    let listing = match docker(&agent_connectors_argv(project, agent)).await {
        Ok(listing) => listing,
        Err(err) => {
            return vec![format!(
                "could not list the connector containers already running for '{agent}': {err}"
            )]
        }
    };
    let stale = connectors_to_reap(&parse_agent_connectors(&listing), desired);
    let mut problems = Vec::new();
    for id in stale {
        if let Err(err) = remove_container(&id).await {
            problems.push(format!(
                "could not remove a connector container this bundle no longer declares: {err}"
            ));
        }
    }
    problems
}

/// The uid a connector container runs as, mirroring `render_deployment`'s
/// `runAsUser`.
const CONNECTOR_UID: &str = "65532:65532";

/// Everything `docker run` needs to start one hosted connector.
///
/// Field for field the container `connector_render.render_deployment` renders:
/// substituted `args`, substituted `env`, declared secrets, `secret_files`, the
/// hardening set and the port. An approximation does not degrade gracefully --
/// dropping `args` silently restores a server's default tool surface.
#[derive(Debug, Clone)]
pub struct ConnectorStartSpec {
    pub image: String,
    pub container_name: String,
    pub network: String,
    /// The Service DNS name the runner independently derives and dials.
    pub alias: String,
    pub args: Vec<String>,
    /// Substituted `env` entries, forwarded as `-e NAME=VALUE`.
    pub env: Vec<(String, String)>,
    /// Declared secret NAMES, forwarded as a bare `-e NAME`.
    pub secret_names: Vec<String>,
    /// Named volume subpath mounts for the runtime credential files.
    pub mounts: Vec<String>,
    pub labels: Vec<String>,
    /// Resolved secret values handed to the Docker CLI child process only, so
    /// they never enter argv. The same rule [`StartSpec::docker_env`] follows.
    pub docker_env: Vec<(String, String)>,
}

impl ConnectorStartSpec {
    /// Resolve one declared connector into the container that runs it.
    #[allow(clippy::too_many_arguments)]
    pub fn from_declaration(
        connector: &str,
        spec: &crate::connector_build::ConnectorSpecDecl,
        image: &str,
        identity: &crate::connector_build::ConnectorScope,
        network: &str,
        project: &str,
        secret_volumes: &crate::connector_build::ConnectorSecretVolumes,
        secret_values: &std::collections::BTreeMap<String, String>,
        caller_public_key: Option<&str>,
    ) -> Result<Self> {
        if crate::connector_build::is_hosted(spec) {
            let key = caller_public_key.unwrap_or("").trim();
            if key.is_empty() {
                bail!(
                    "hosted_connector_requires_caller_key: a hosted connector needs a caller public key"
                );
            }
        }
        crate::connector_build::refuse_out_of_band_secrets(connector, spec)?;
        let subs = crate::connector_build::connector_substitutions(identity, connector, spec.port);
        let secret_names = crate::connector_build::declared_secret_names(spec);
        let docker_env: Vec<(String, String)> = secret_names
            .iter()
            .filter_map(|name| {
                secret_values
                    .get(name)
                    .map(|value| (name.clone(), value.clone()))
            })
            .collect();
        Ok(Self {
            image: image.to_string(),
            container_name: format!("curie-connector-{project}-{connector}"),
            network: network.to_string(),
            alias: crate::connector_build::service_dns(
                &identity.release,
                &identity.agent,
                connector,
                &identity.namespace,
            ),
            args: spec
                .args
                .iter()
                .map(|arg| crate::connector_build::substitute(arg, &subs))
                .collect(),
            env: spec
                .env
                .iter()
                .map(|(key, value)| {
                    (
                        key.clone(),
                        crate::connector_build::substitute(value, &subs),
                    )
                })
                .collect(),
            secret_names,
            mounts: {
                let mut mounts: Vec<String> = secret_volumes
                    .mounts(connector, spec)?
                    .iter()
                    .map(crate::connector_build::ConnectorSecretMount::docker_mount)
                    .collect();
                // Where the rendered pod has its scratch emptyDir (#5415): the
                // only writable path beside a read-only root, bounded, and
                // writable by the non-root connector user.
                if let Some(scratch) = &spec.scratch {
                    let Some(bytes) =
                        crate::connector_build::scratch_size_bytes(&scratch.size_limit)
                    else {
                        bail!(
                            "connectors.bad_scratch_size: connector {connector} declares \
                             scratch.size_limit {:?}; it must be a whole number of bytes with \
                             an optional Ki, Mi or Gi suffix, from 1Mi to 64Gi",
                            scratch.size_limit
                        );
                    };
                    mounts.push(format!(
                        "type=tmpfs,destination={},tmpfs-size={bytes},tmpfs-mode=1777",
                        scratch.path
                    ));
                }
                mounts
            },
            labels: {
                let mut labels = vec![
                    CLI_MANAGED_LABEL.to_string(),
                    CONNECTOR_COMPONENT_LABEL.to_string(),
                    connector_project_label(project),
                ];
                labels.extend(
                    connector_identity_labels(
                        &identity.agent,
                        &crate::connector_build::object_name(
                            &identity.release,
                            &identity.agent,
                            connector,
                        ),
                    )
                    .into_iter()
                    .map(|(key, value)| format!("{key}={value}")),
                );
                labels.extend(
                    secret_volumes
                        .labels(connector)
                        .into_iter()
                        .map(|(key, value)| format!("{key}={value}")),
                );
                labels
            },
            docker_env,
        })
    }

    /// The `docker run` argument vector (after the `docker` executable).
    ///
    /// No `-p`, ever: the runner reaches the connector over the private network
    /// by alias, so a published port would collide between two concurrent
    /// bundles and expose a credential-holding server on the host.
    pub fn run_args(&self) -> Vec<String> {
        let mut args: Vec<String> = vec![
            "run".into(),
            "-d".into(),
            "--name".into(),
            self.container_name.clone(),
            "--network".into(),
            self.network.clone(),
            "--network-alias".into(),
            self.alias.clone(),
        ];
        // Hardened by construction, exactly as the rendered pod is. The bundle
        // author never writes this, so the author cannot omit it.
        args.extend([
            "--read-only".to_string(),
            "--cap-drop".to_string(),
            "ALL".to_string(),
            "--security-opt".to_string(),
            "no-new-privileges".to_string(),
            "--user".to_string(),
            CONNECTOR_UID.to_string(),
        ]);
        for label in &self.labels {
            args.push("--label".into());
            args.push(label.clone());
        }
        for (key, value) in &self.env {
            args.push("-e".into());
            args.push(format!("{key}={value}"));
        }
        // The bare NAME: the value travels to the Docker CLI child's
        // environment instead, so it never lands in `ps -ef`.
        for name in &self.secret_names {
            args.push("-e".into());
            args.push(name.clone());
        }
        for mount in &self.mounts {
            args.push("--mount".into());
            args.push(mount.clone());
        }
        args.push(self.image.clone());
        args.extend(self.args.iter().cloned());
        args
    }
}

/// One step of a connector teardown, in the order it must run.
#[derive(Debug, Clone)]
pub enum ConnectorTeardownStep {
    /// List the containers this project's connectors created, by label.
    ReapLabeled(crate::ops::OpsCommand),
    RemoveSecretVolumes(String),
    RemoveNetwork(crate::ops::OpsCommand),
}

/// Remove containers before their private credential volumes and network.
pub fn connector_teardown_plan(project: &str, network: Option<&str>) -> Vec<ConnectorTeardownStep> {
    let mut steps = vec![
        ConnectorTeardownStep::ReapLabeled(crate::connector_build::plain_command(
            "docker",
            vec![
                "ps".into(),
                "-a".into(),
                "-q".into(),
                "--filter".into(),
                format!("label={CLI_MANAGED_LABEL}"),
                "--filter".into(),
                format!("label={CONNECTOR_COMPONENT_LABEL}"),
                "--filter".into(),
                format!("label={}", connector_project_label(project)),
            ],
        )),
        ConnectorTeardownStep::RemoveSecretVolumes(project.to_string()),
    ];
    if let Some(network) = network {
        steps.push(ConnectorTeardownStep::RemoveNetwork(
            crate::connector_build::plain_command(
                "docker",
                vec!["network".into(), "rm".into(), network.to_string()],
            ),
        ));
    }
    steps
}

/// Run a connector teardown plan, tolerating what is already gone.
///
/// Every failure is a warning rather than a hard stop: a teardown that refuses
/// to finish leaves the operator worse off than one that reports what it could
/// not remove.
pub async fn run_connector_teardown(steps: &[ConnectorTeardownStep]) -> Vec<String> {
    let mut problems = Vec::new();
    for step in steps {
        match step {
            ConnectorTeardownStep::ReapLabeled(command) => match docker(&command.argv()).await {
                Ok(listing) => {
                    let ids: Vec<String> = listing
                        .lines()
                        .map(str::trim)
                        .filter(|line| !line.is_empty())
                        .map(str::to_string)
                        .collect();
                    if ids.is_empty() {
                        continue;
                    }
                    for id in ids {
                        if let Err(err) = remove_container(&id).await {
                            problems.push(format!("could not remove connector container: {err}"));
                        }
                    }
                }
                Err(err) => problems.push(format!("could not list connector containers: {err}")),
            },
            ConnectorTeardownStep::RemoveSecretVolumes(project) => {
                let report = reap_filtered(&[
                    ("label", CLI_MANAGED_LABEL),
                    ("label", CONNECTOR_SECRET_COMPONENT_LABEL),
                    ("label", &connector_project_label(project)),
                ])
                .await;
                if let Some(err) = report.error {
                    problems.push(format!("could not remove credential copy helpers: {err}"));
                }
                if let Err(err) = remove_connector_secret_volumes(project, None, None).await {
                    problems.push(err.to_string());
                }
            }
            ConnectorTeardownStep::RemoveNetwork(command) => {
                if let Err(err) = docker(&command.argv()).await {
                    let text = err.to_string();
                    if !text.contains("No such network") && !text.contains("not found") {
                        problems.push(format!("could not remove the connector network: {err}"));
                    }
                }
            }
        }
    }
    problems
}

#[cfg(test)]
mod connector_inspect_batch_tests {
    use super::*;

    #[test]
    fn connector_inspect_command_batches_all_container_refs() {
        let cmd = build_connector_inspect_command(&["cid-1", "cid-2", "cid-3"]);
        assert_eq!(cmd.program, "docker");
        assert_eq!(
            cmd.argv(),
            vec![
                "inspect",
                "--format",
                CONNECTOR_INSPECT_FORMAT,
                "cid-1",
                "cid-2",
                "cid-3",
            ]
        );
    }

    #[test]
    fn parse_batched_connector_runtime_states_parses_multiple_containers_in_order() {
        let containers = vec![
            ("alpha".to_string(), "cid-1".to_string()),
            ("beta".to_string(), "cid-2".to_string()),
            ("gamma".to_string(), "cid-3".to_string()),
        ];
        let stdout = "\
running\ttrue\tfalse\t0\t0\thealthy\n\
running\ttrue\tfalse\t0\t1\tstarting\n\
exited\tfalse\tfalse\t137\t2\tnone\n";

        let states = parse_batched_connector_runtime_states(&containers, stdout)
            .expect("valid batched inspect output");
        assert_eq!(states.len(), 3);
        assert_eq!(states[0].status, "running");
        assert!(states[0].running);
        assert_eq!(states[0].health.as_deref(), Some("healthy"));

        assert_eq!(states[1].restart_count, 1);
        assert_eq!(states[1].health.as_deref(), Some("starting"));

        assert_eq!(states[2].status, "exited");
        assert!(!states[2].running);
        assert_eq!(states[2].exit_code, 137);
        assert_eq!(states[2].health, None);
    }

    #[test]
    fn parse_batched_connector_runtime_states_rejects_mismatched_line_count_or_malformed_line() {
        let containers = vec![
            ("alpha".to_string(), "cid-1".to_string()),
            ("beta".to_string(), "cid-2".to_string()),
        ];
        let err = parse_batched_connector_runtime_states(
            &containers,
            "running\ttrue\tfalse\t0\t0\thealthy\n",
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("unreadable readiness state"),
            "{err}"
        );

        let err = parse_batched_connector_runtime_states(
            &containers,
            "running\ttrue\tfalse\t0\t0\thealthy\nbogus-line\n",
        )
        .unwrap_err();
        assert!(err.to_string().contains("beta"), "{err}");
    }
}
