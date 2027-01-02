//! `curie local <up|down|status>`: wrap the repo's local dev stack
//! (`compose.dev.yaml`: Postgres + Valkey + Langfuse + ClickHouse + RustFS +
//! OTel) the same way `ops.rs` wraps Helm -- a deliberately thin CLI over
//! `docker compose`, which stays the source of truth. Each verb builds its
//! command line as a pure function returning an [`OpsCommand`]; the executor
//! (or the `--dry-run` printer) consumes it, so argv construction stays
//! unit-testable with no Docker daemon.

use std::collections::BTreeMap;
use std::future::Future;
use std::path::Path;

use anyhow::{bail, Context, Result};

use crate::commands::OLLAMA_PORT;
use crate::docker;
use crate::ops::{plain, require_on_path, run_capture, run_step, CmdArg, OpsCommand};

/// Dev-channel local-candidate filename probed by the artifact resolver.
pub const DEFAULT_COMPOSE_FILE: &str = "compose.dev.yaml";

/// The default compose project when the caller supplies no isolation contract.
/// Every local compose child still passes `-p` this value rather than deriving
/// the project from the working-directory basename.
pub const COMPOSE_PROJECT: &str = "curie";

/// Default named runner network in `compose.dev.yaml`. Isolation remaps it to
/// `{project}_runner`.
pub const DEFAULT_DOCKER_NETWORK: &str = "curie_runner";

/// Default published Postgres host port in `compose.dev.yaml`.
pub const DEFAULT_POSTGRES_PORT: u16 = 25432;

/// Isolation is all-or-nothing. These names must be set together whenever the
/// caller selects a custom project or extra compose files.
const ISOLATION_ENV: &[&str] = &[
    "CURIE_API_URL",
    "VALKEY_HOST",
    "VALKEY_PORT",
    "S3_ENDPOINT_URL",
    "CURIE_DOCKER_NETWORK",
    "CURIE_LOCAL_STUB_PORT",
    "CURIE_LOCAL_GATEWAY_PORT",
    "CURIE_LOCAL_POSTGRES_HOST",
    "CURIE_LOCAL_POSTGRES_PORT",
    "CURIE_LOCAL_IMAGE_TAG",
];

/// One explicit resource configuration for every local CLI consumer (#2780).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalResources {
    pub project: String,
    pub compose_files: Vec<String>,
    pub api_url: String,
    pub valkey_host: String,
    pub valkey_port: u16,
    pub postgres_host: String,
    pub postgres_port: u16,
    pub s3_endpoint: String,
    pub docker_network: String,
    pub stub_port: u16,
    pub gateway_port: u16,
    pub image_tag: String,
}

impl LocalResources {
    /// Shared default stack: project `curie`, one compose file, published ports.
    pub fn shared_default(compose_file: impl Into<String>) -> Self {
        Self {
            project: COMPOSE_PROJECT.to_string(),
            compose_files: vec![compose_file.into()],
            api_url: crate::message::DEFAULT_LOCAL_API_URL.to_string(),
            valkey_host: "localhost".to_string(),
            valkey_port: crate::message::DEFAULT_LOCAL_VALKEY_PORT,
            postgres_host: "localhost".to_string(),
            postgres_port: DEFAULT_POSTGRES_PORT,
            s3_endpoint: "http://localhost:29000".to_string(),
            docker_network: DEFAULT_DOCKER_NETWORK.to_string(),
            stub_port: crate::message::DEFAULT_LOCAL_STUB_PORT,
            gateway_port: 8081,
            image_tag: "dev".to_string(),
        }
    }

    pub fn isolated(&self) -> bool {
        self.project != COMPOSE_PROJECT || self.compose_files.len() > 1
    }
}

/// Resolve isolation from the process environment, or the shared default stack.
pub fn current_resources() -> Result<LocalResources> {
    resolve_local_resources(None, Vec::new(), DEFAULT_COMPOSE_FILE.to_string(), false)
}

/// The Docker volume holding this tier's Ollama model cache: compose's
/// `ollama_data` under the pinned `curie` project name that `up_command`
/// injects as `COMPOSE_PROJECT_NAME`. Hardcoded to match the compose file, the
/// same way `ENDPOINTS` is, and guarded by
/// `compose_ollama_volume_and_image_match_the_compose_file`.
pub const COMPOSE_OLLAMA_VOLUME: &str = "curie_ollama_data";

#[derive(Clone, Copy)]
enum EndpointTier {
    Core,
    Ui,
    Observability,
    /// RustFS, which also runs when the stack keeps its bundles there.
    Storage,
}

/// The service endpoints the dev stack exposes, as committed in
/// `compose.dev.yaml`'s port mappings. Printed after `local up` so the operator
/// has the URLs in hand. Hardcoded to match the compose file (see the
/// `endpoints_match_compose_file` test, which asserts the file still maps them).
///
/// Each row declares which tier starts it so `up` never advertises a URL for a
/// service it did not start.
const ENDPOINTS: &[(&str, &str, EndpointTier)] = &[
    // The three observability port literals live once, in `observability.rs`
    // (#460); these rows reference them so the two cannot drift. Values are
    // unchanged, so `endpoints_match_compose_file` stays green.
    (
        "Curie API",
        crate::observability::LOCAL_API_URL,
        EndpointTier::Core,
    ),
    (
        "Curie Console",
        crate::observability::LOCAL_CONSOLE_URL,
        EndpointTier::Ui,
    ),
    (
        "Langfuse UI",
        crate::observability::LOCAL_LANGFUSE_URL,
        EndpointTier::Observability,
    ),
    ("Postgres", "localhost:25432", EndpointTier::Core),
    ("Valkey", "localhost:26379", EndpointTier::Core),
    (
        "ClickHouse HTTP",
        "localhost:28123",
        EndpointTier::Observability,
    ),
    ("RustFS S3", "localhost:29000", EndpointTier::Storage),
    ("RustFS console", "localhost:29001", EndpointTier::Storage),
    ("OTel gRPC", "localhost:24317", EndpointTier::Observability),
    ("OTel HTTP", "localhost:24318", EndpointTier::Observability),
];

fn advertised_endpoints(
    resources: &LocalResources,
    minimal: bool,
    observability: bool,
    rustfs_bundles: bool,
) -> Vec<(String, String)> {
    if !resources.isolated() {
        return ENDPOINTS
            .iter()
            .filter(|(_, _, tier)| match tier {
                EndpointTier::Core => true,
                EndpointTier::Ui => !minimal,
                EndpointTier::Observability => observability,
                EndpointTier::Storage => observability || rustfs_bundles,
            })
            .map(|(label, url, _)| ((*label).to_string(), (*url).to_string()))
            .collect();
    }
    vec![
        ("Curie API".into(), resources.api_url.clone()),
        (
            "Postgres".into(),
            format!("{}:{}", resources.postgres_host, resources.postgres_port),
        ),
        (
            "Valkey".into(),
            format!("{}:{}", resources.valkey_host, resources.valkey_port),
        ),
        ("RustFS S3".into(), resources.s3_endpoint.clone()),
    ]
}

/// Credential env vars the compose stack forwards from the shell (bare names in
/// `compose.dev.yaml`). Any one set non-empty makes `local up` go live, matching
/// `skill up`. Empty counts as unset (the empty-string-is-not-a-credential rule).
pub const CREDENTIAL_ENV_VARS: &[&str] = &[
    "CURIE_CREDENTIALS",
    "ANTHROPIC_API_KEY",
    "CLAUDE_CODE_OAUTH_TOKEN",
];

/// The model mode `local up` resolves from the shell so the local tier reaches
/// skill-tier parity: a credential present makes local go live exactly like
/// `skill up`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ModelMode {
    /// A credential is present and fake is not pinned truthy: inject
    /// CURIE_FAKE_MODEL=0 so local goes live like `skill up`.
    LiveFromCredential,
    /// A credential is present but CURIE_FAKE_MODEL is pinned truthy: run fake
    /// anyway (the operator asked for it) but warn loudly.
    FakePinnedDespiteCredential,
    /// No credential: compose's fake default stands; nothing to inject.
    DefaultFake,
}

/// Match the runner's truthy parse of `CURIE_FAKE_MODEL`
/// (`runner/src/curie_runner/__main__.py`): lowercase one of `1`/`true`/`yes`.
/// The runtime's own reading of `CURIE_FAKE_MODEL`. Shared with the eval
/// sweep's worker probe (`message::probe_fake_model`) so the CLI judges a
/// deployed worker's fake-ness by the same rule the worker judges itself.
pub(crate) fn fake_model_is_truthy(v: &str) -> bool {
    matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes")
}

/// Pure parity core. `explicit_fake_model` is the shell CURIE_FAKE_MODEL (None
/// when unset or empty). `has_credential` is whether any CREDENTIAL_ENV_VARS is
/// set non-empty.
pub fn resolve_model_mode(explicit_fake_model: Option<&str>, has_credential: bool) -> ModelMode {
    if !has_credential {
        return ModelMode::DefaultFake;
    }
    match explicit_fake_model {
        Some(v) if fake_model_is_truthy(v) => ModelMode::FakePinnedDespiteCredential,
        _ => ModelMode::LiveFromCredential,
    }
}

/// The single injection step every worker-restarting command shares: flip
/// compose's fake default to live when (and only when) a credential is present
/// and fake is not explicitly pinned. `FakePinnedDespiteCredential` and
/// `DefaultFake` return `None` so compose's `${CURIE_FAKE_MODEL:-1}` default
/// stands. This is the one place that decision is made -- `up_command` and
/// `local comms`'s connect/disconnect commands all call it instead of each
/// re-deriving the pair inline, which is what let `local comms` drift out of
/// parity with `local up` (issue #450).
pub fn fake_model_env_override(mode: ModelMode) -> Option<(String, String)> {
    match mode {
        ModelMode::LiveFromCredential => Some(("CURIE_FAKE_MODEL".into(), "0".into())),
        ModelMode::FakePinnedDespiteCredential | ModelMode::DefaultFake => None,
    }
}

/// The other injection step every worker-restarting command shares: suppress
/// the OTel and Langfuse endpoints when the observability stack is not running
/// (default `core` + `ui` or `--minimal`). `otel-collector` and `langfuse-web`
/// belong to the `observability` / `full` profiles, so without `--observability`
/// there is no collector or Langfuse instance to reach, and every span or read
/// would otherwise pay a synchronous DNS retry against an absent host. An empty
/// value (not an absent one) is what does it: compose writes the endpoints as
/// `${VAR-...}`, whose `-` (unset-only) form substitutes its default only when
/// the var is UNSET, so exporting them empty resolves to empty. `false` returns
/// no overrides, so compose's shipped observability defaults stand.
pub fn otel_endpoint_env_override(suppress: bool) -> Vec<(String, String)> {
    if suppress {
        vec![
            ("OTEL_EXPORTER_OTLP_ENDPOINT".into(), String::new()),
            (
                "CURIE_WORKER_OTEL_EXPORTER_OTLP_ENDPOINT".into(),
                String::new(),
            ),
            ("LANGFUSE_HOST".into(), String::new()),
        ]
    } else {
        Vec::new()
    }
}

/// Snapshot the shell for the parity decision. An empty CURIE_FAKE_MODEL is
/// treated as unset (matches compose's `${CURIE_FAKE_MODEL:-1}` and the
/// empty-string-is-not-a-credential rule); a credential is any non-empty
/// CREDENTIAL_ENV_VARS value.
pub fn model_mode_from_env() -> ModelMode {
    model_mode_from_env_with_file_credential(false)
}

/// The shell parity decision, folding in whether an opt-in `.env` supplied a
/// model credential the shell did not (#749). `file_has_credential` makes the
/// stack go live exactly like a shell credential would, unless the shell pins
/// `CURIE_FAKE_MODEL` truthy -- in which case the pin still wins
/// (`FakePinnedDespiteCredential`). Reads the shell for the pin and for its own
/// credentials; a `.env`-only credential is the sole extra input.
pub fn model_mode_from_env_with_file_credential(file_has_credential: bool) -> ModelMode {
    let explicit = std::env::var("CURIE_FAKE_MODEL")
        .ok()
        .filter(|s| !s.is_empty());
    let has_credential = file_has_credential
        || CREDENTIAL_ENV_VARS
            .iter()
            .any(|v| std::env::var(v).map(|s| !s.is_empty()).unwrap_or(false));
    resolve_model_mode(explicit.as_deref(), has_credential)
}

/// Resolve the opt-in bundle `.env` plan for `local up` (#749, ADR-0070): the
/// model credentials to inject into the compose child, plus the effective model
/// mode. Pure -- the shell-presence predicate and the explicit `CURIE_FAKE_MODEL`
/// pin are injected -- so both the precedence (shell env wins over `.env`) and
/// the "a `.env`-only credential still boots live" rule are unit-testable without
/// touching the process environment.
///
/// `parsed` is the recognized model-credential names read from the file;
/// `shell_present(name)` is whether the shell already exports it non-empty (a
/// shell value always wins, so a present name is never taken from the file);
/// `explicit_fake_model` / `shell_has_credential` are the shell inputs to the
/// parity decision. The returned credentials are only those absent from the
/// shell, ready to be attached as masked `secret_env` (never argv).
pub fn resolve_env_file_up_plan(
    parsed: &[(String, String)],
    shell_present: &dyn Fn(&str) -> bool,
    explicit_fake_model: Option<&str>,
    shell_has_credential: bool,
) -> (Vec<(String, String)>, ModelMode) {
    let creds = crate::commands::resolve_env_file_credentials(parsed, shell_present);
    let has_credential = shell_has_credential || !creds.is_empty();
    let mode = resolve_model_mode(explicit_fake_model, has_credential);
    (creds, mode)
}

/// Read the opt-in bundle `.env` and resolve the credentials `local up` should
/// inject plus the effective model mode, from the live process environment. A
/// `None` path means no file is read (returns no credentials and the shell-only
/// mode). Thin IO wrapper over the pure [`resolve_env_file_up_plan`]; the file
/// is parsed for the recognized model-credential names only, every other key
/// ignored.
pub fn load_env_file_up_plan(
    env_file: Option<&Path>,
) -> Result<(Vec<(String, String)>, ModelMode)> {
    let Some(path) = env_file else {
        return Ok((Vec::new(), model_mode_from_env()));
    };
    let parsed = crate::commands::parse_credential_env_file(path)?;
    let explicit = std::env::var("CURIE_FAKE_MODEL")
        .ok()
        .filter(|s| !s.is_empty());
    let shell_has_credential = CREDENTIAL_ENV_VARS
        .iter()
        .any(|v| crate::commands::env_credential_present(v));
    Ok(resolve_env_file_up_plan(
        &parsed,
        &|name| crate::commands::env_credential_present(name),
        explicit.as_deref(),
        shell_has_credential,
    ))
}

/// Flags shared by every `local` verb.
pub struct LocalOpts {
    /// Selected compose project, ordered compose files, and matching endpoints.
    pub resources: LocalResources,
    pub dry_run: bool,
    pub minimal: bool,
    pub observability: bool,
    pub local_model: Option<String>,
    pub slack: bool,
    /// Model mode resolved from the shell (skill-tier parity). Only `up`
    /// consumes it; `down`/`status` set `DefaultFake`.
    pub model_mode: ModelMode,
    /// Opt-in bundle-local `.env` path (#749, ADR-0070): the LOWEST-priority
    /// model-credential source for the compose stack, so a bundle boots live
    /// with no `set -a; source .env` step. `None` means no file is read. Only
    /// `up` consumes it; the other verbs set `None`.
    pub env_file: Option<std::path::PathBuf>,
    /// Opt in to downloading the `--local-model` assets this run (ADR 0093).
    /// Without it, `up` refuses rather than fetching ~11.4 GB implicitly. Only
    /// `up` consumes it; the other verbs set `false`.
    pub pull_model: bool,
    /// Build the stack's images from THIS checkout instead of pulling the
    /// published ones (#1915). Only `up` consumes it.
    ///
    /// Without it a contributor gets a source-built CLI talking to whatever the
    /// registry last published, and the gap shows up as a serde error about a
    /// field name or a missing Python module inside a container.
    ///
    /// `None` means no `--build` was requested. `Some` carries
    /// [`ensure_build_reaches_the_stack`]'s answer, so the code that prints the
    /// build's success line reads what the guard found rather than assuming it.
    pub build: Option<BuildReach>,
    /// The image env the RUNNING stack is already on (#1925), resolved from the
    /// live api container by [`resolve_stack_image_env`] rather than from this
    /// invocation's shell. Empty means "nothing running, or unreadable", in
    /// which case compose's own `${VAR:-latest}` defaults stand.
    ///
    /// Every verb that recreates a service consumes it. `--build` supersedes it:
    /// that flag has just re-tagged the images, so the tag it built is the
    /// answer and the running stack's is the stale one.
    pub stack_image_env: Vec<(String, String)>,
    /// Whether this stack keeps its agent bundles in RustFS, resolved by
    /// [`crate::local_bundle_store::uses_rustfs`]. Every verb that recreates the
    /// api or the worker needs it: they must all read the store that holds them.
    pub rustfs_bundles: bool,
    /// The compose environment of this stack's saved Software Factory, from
    /// [`crate::local_factory::saved_compose_env`]. Empty without a factory.
    /// Every verb that recreates the api or the worker needs it too.
    pub factory_env: Vec<(String, String)>,
}

impl LocalOpts {
    pub fn for_file(file: impl Into<String>) -> Self {
        Self {
            resources: LocalResources::shared_default(file),
            dry_run: false,
            minimal: false,
            observability: false,
            local_model: None,
            slack: false,
            model_mode: ModelMode::DefaultFake,
            env_file: None,
            pull_model: false,
            build: None,
            stack_image_env: Vec::new(),
            rustfs_bundles: false,
            factory_env: Vec::new(),
        }
    }

    pub fn project(&self) -> &str {
        &self.resources.project
    }

    pub fn files(&self) -> &[String] {
        &self.resources.compose_files
    }

    pub fn file(&self) -> &str {
        self.resources
            .compose_files
            .first()
            .map(String::as_str)
            .unwrap_or(DEFAULT_COMPOSE_FILE)
    }
}

fn env_nonempty(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

fn isolation_usage(missing: &[String]) -> anyhow::Error {
    crate::exit::CliError::usage(format!(
        "custom Compose project, ordered compose files, and matching host endpoints must be set all together; incomplete isolation is missing {}",
        missing.join(", ")
    ))
    .with_fix(
        "set COMPOSE_PROJECT_NAME with COMPOSE_FILE (base compose.dev.yaml then an override) \
         and the matching CURIE_API_URL, VALKEY_HOST, VALKEY_PORT, S3_ENDPOINT_URL, \
         CURIE_DOCKER_NETWORK, CURIE_LOCAL_STUB_PORT, CURIE_LOCAL_GATEWAY_PORT, CURIE_LOCAL_POSTGRES_HOST, \
         CURIE_LOCAL_POSTGRES_PORT and CURIE_LOCAL_IMAGE_TAG",
    )
    .into()
}

fn parse_local_resources(
    project_flag: Option<String>,
    file_flags: Vec<String>,
    default_file: String,
    build: bool,
) -> Result<(LocalResources, bool)> {
    let compose_file_env = env_nonempty("COMPOSE_FILE");
    let project_env = env_nonempty("COMPOSE_PROJECT_NAME");
    if compose_file_env.is_some() && project_flag.is_none() && project_env.is_none() {
        return Err(
            crate::exit::CliError::usage("COMPOSE_FILE requires COMPOSE_PROJECT_NAME")
                .with_fix("export COMPOSE_PROJECT_NAME with COMPOSE_FILE, or pass --project")
                .into(),
        );
    }

    let mut files = file_flags;
    if files.is_empty() {
        if let Some(value) = compose_file_env {
            files = value
                .split(':')
                .filter(|part| !part.is_empty())
                .map(|part| part.to_string())
                .collect();
        }
    }
    let project = project_flag.or(project_env);
    let isolated = project.as_deref().is_some_and(|p| p != COMPOSE_PROJECT) || files.len() > 1;

    if !isolated {
        let file = files.into_iter().next().unwrap_or(default_file);
        return Ok((LocalResources::shared_default(file), false));
    }

    let project = project.ok_or_else(|| isolation_usage(&["COMPOSE_PROJECT_NAME".into()]))?;
    if !project
        .chars()
        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '-')
        || !project
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
    {
        return Err(crate::exit::CliError::usage(
            "COMPOSE_PROJECT_NAME must be a nonempty lowercase Compose project name",
        )
        .into());
    }

    let mut missing: Vec<String> = Vec::new();
    if files.len() < 2 {
        missing.push("ordered compose files (base then override)".into());
    }
    let values: Vec<(&str, Option<String>)> = ISOLATION_ENV
        .iter()
        .map(|name| (*name, env_nonempty(name)))
        .collect();
    for (name, value) in &values {
        if value.is_none() {
            missing.push((*name).to_string());
        }
    }
    if !missing.is_empty() {
        return Err(isolation_usage(&missing));
    }

    for path in &files {
        let p = std::path::Path::new(path);
        if !p.is_absolute() {
            return Err(crate::exit::CliError::usage(
                "isolated COMPOSE_FILE paths must be existing absolute compose files",
            )
            .into());
        }
        if !p.is_file() {
            return Err(crate::exit::CliError::usage(format!(
                "isolated compose file does not exist: {path}"
            ))
            .into());
        }
    }
    if build {
        let base = std::path::Path::new(&files[0]);
        let canonical = std::env::current_dir()
            .ok()
            .map(|cwd| cwd.join(DEFAULT_COMPOSE_FILE))
            .and_then(|path| path.canonicalize().ok());
        let base_canonical = base.canonicalize().ok();
        if canonical.is_none() || base_canonical != canonical {
            return Err(crate::exit::CliError::usage(
                "--build isolation requires this checkout's compose.dev.yaml as the first compose file",
            )
            .with_fix("pass -f $PWD/compose.dev.yaml -f /abs/path/override.yaml")
            .into());
        }
    }

    let get = |name: &str| -> String {
        values
            .iter()
            .find(|(n, _)| *n == name)
            .and_then(|(_, v)| v.clone())
            .expect("isolation env present after missing check")
    };

    let resources = LocalResources {
        project: project.clone(),
        compose_files: files.clone(),
        api_url: get("CURIE_API_URL"),
        valkey_host: get("VALKEY_HOST"),
        valkey_port: get("VALKEY_PORT")
            .parse()
            .map_err(|_| crate::exit::CliError::usage("VALKEY_PORT must be a TCP port"))?,
        postgres_host: get("CURIE_LOCAL_POSTGRES_HOST"),
        postgres_port: get("CURIE_LOCAL_POSTGRES_PORT").parse().map_err(|_| {
            crate::exit::CliError::usage("CURIE_LOCAL_POSTGRES_PORT must be a TCP port")
        })?,
        s3_endpoint: get("S3_ENDPOINT_URL"),
        docker_network: get("CURIE_DOCKER_NETWORK"),
        stub_port: get("CURIE_LOCAL_STUB_PORT").parse().map_err(|_| {
            crate::exit::CliError::usage("CURIE_LOCAL_STUB_PORT must be a TCP port")
        })?,
        gateway_port: get("CURIE_LOCAL_GATEWAY_PORT").parse().map_err(|_| {
            crate::exit::CliError::usage("CURIE_LOCAL_GATEWAY_PORT must be a TCP port")
        })?,
        image_tag: get("CURIE_LOCAL_IMAGE_TAG"),
    };
    let _ = values;
    Ok((resources, true))
}

/// Resolve the one local resource configuration from CLI flags and env.
pub fn resolve_local_resources(
    project_flag: Option<String>,
    file_flags: Vec<String>,
    default_file: String,
    build: bool,
) -> Result<LocalResources> {
    let (resources, isolated) =
        parse_local_resources(project_flag, file_flags, default_file, build)?;
    if isolated {
        validate_isolated_override(&resources, build)?;
    }
    Ok(resources)
}

fn build_merged_compose_config_command(
    resources: &LocalResources,
    build: bool,
) -> std::process::Command {
    let mut cmd = std::process::Command::new("docker");
    cmd.arg("compose")
        .arg("--profile")
        .arg("full")
        .arg("-p")
        .arg(&resources.project);
    for file in &resources.compose_files {
        cmd.arg("-f").arg(file);
    }
    cmd.args(["config", "--format", "json"]);
    cmd.env("COMPOSE_PROJECT_NAME", &resources.project);
    cmd.env("CURIE_DOCKER_NETWORK", &resources.docker_network);
    if build {
        cmd.env("CURIE_BASE_TAG", &resources.image_tag);
        for image in source_images_for(false) {
            if let Some(name) = image.env {
                cmd.env(name, source_image_ref(image.image, &resources.image_tag));
            }
        }
    }
    cmd
}

fn parse_merged_compose_config_output(output: std::process::Output) -> Result<serde_json::Value> {
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(crate::exit::CliError::usage(format!(
            "isolated docker compose config failed: {}",
            stderr.trim()
        ))
        .into());
    }
    serde_json::from_slice(&output.stdout).map_err(|err| {
        crate::exit::CliError::usage(format!(
            "isolated docker compose config was not JSON: {err}"
        ))
        .into()
    })
}

/// Run a synchronous subprocess without stalling a multi-threaded Tokio worker.
fn run_blocking_command(mut cmd: std::process::Command) -> std::io::Result<std::process::Output> {
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        if matches!(
            handle.runtime_flavor(),
            tokio::runtime::RuntimeFlavor::MultiThread
        ) {
            return tokio::task::block_in_place(|| cmd.output());
        }
    }
    cmd.output()
}

fn merged_compose_config(resources: &LocalResources, build: bool) -> Result<serde_json::Value> {
    let cmd = build_merged_compose_config_command(resources, build);
    let output = run_blocking_command(cmd).map_err(|err| {
        crate::exit::CliError::usage(format!(
            "isolated compose config could not run docker compose: {err}"
        ))
    })?;
    parse_merged_compose_config_output(output)
}

fn service_environment(config: &serde_json::Value, service: &str) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    let env = &config["services"][service]["environment"];
    if let Some(obj) = env.as_object() {
        for (key, value) in obj {
            let rendered = match value {
                serde_json::Value::String(text) => text.clone(),
                serde_json::Value::Number(number) => number.to_string(),
                serde_json::Value::Bool(flag) => flag.to_string(),
                serde_json::Value::Null => String::new(),
                other => other.to_string(),
            };
            map.insert(key.clone(), rendered);
        }
    } else if let Some(entries) = env.as_array() {
        for item in entries {
            if let Some(entry) = item.as_str() {
                if let Some((key, value)) = entry.split_once('=') {
                    map.insert(key.to_string(), value.to_string());
                }
            }
        }
    }
    map
}

fn validate_isolated_override(resources: &LocalResources, build: bool) -> Result<()> {
    let config = merged_compose_config(resources, build)?;
    validate_isolated_override_config(resources, build, &config)
}

fn validate_isolated_override_config(
    resources: &LocalResources,
    build: bool,
    config: &serde_json::Value,
) -> Result<()> {
    let worker = service_environment(config, "curie-worker");
    let required = [
        (
            "DATABASE_URL",
            format!("{}:{}", resources.postgres_host, resources.postgres_port),
        ),
        ("VALKEY_HOST", resources.valkey_host.clone()),
        ("VALKEY_PORT", resources.valkey_port.to_string()),
        ("S3_ENDPOINT_URL", resources.s3_endpoint.clone()),
        ("CURIE_API_URL", resources.api_url.clone()),
        ("CURIE_DOCKER_NETWORK", resources.docker_network.clone()),
    ];
    for (key, needle) in required {
        let value = worker.get(key).map(String::as_str).unwrap_or("");
        if !value.contains(&needle) {
            return Err(crate::exit::CliError::usage(format!(
                "isolated override does not rebind host-network worker {key} to {needle}; \
                 a ports-only override leaves the worker on the shared stack"
            ))
            .with_fix(
                "override curie-worker environment (DATABASE_URL, VALKEY_HOST, VALKEY_PORT, \
                 S3_ENDPOINT_URL, CURIE_API_URL, CURIE_CHANNEL_GATEWAY_URL, CURIE_DOCKER_NETWORK)",
            )
            .into());
        }
    }
    let api = service_environment(config, "curie-api");
    let gateway_port_matches = |env: &BTreeMap<String, String>| {
        env.get("CURIE_CHANNEL_GATEWAY_URL")
            .and_then(|value| reqwest::Url::parse(value).ok())
            .and_then(|url| url.port_or_known_default())
            == Some(resources.gateway_port)
    };
    if !gateway_port_matches(&worker) || !gateway_port_matches(&api) {
        return Err(
            crate::exit::CliError::usage("isolated callers must use their own gateway").into(),
        );
    }
    let gateway = service_environment(config, "curie-channel-gateway");
    if gateway.get("CURIE_CHANNEL_GATEWAY_PORT") != Some(&resources.gateway_port.to_string())
        || gateway
            .get("SLACK_API_BASE_URL")
            .and_then(|value| reqwest::Url::parse(value).ok())
            .and_then(|url| url.port_or_known_default())
            != Some(resources.stub_port)
    {
        return Err(crate::exit::CliError::usage(
            "isolated override must rebind the gateway listener and its Slack stub endpoint",
        )
        .into());
    }
    let network_name = config["networks"]["curie_runner"]["name"]
        .as_str()
        .unwrap_or("");
    if network_name != resources.docker_network {
        return Err(crate::exit::CliError::usage(format!(
            "isolated override does not name the runner network {}; resolved name is {network_name}",
            resources.docker_network
        ))
        .with_fix("set networks.curie_runner.name to ${COMPOSE_PROJECT_NAME}_runner")
        .into());
    }
    if build {
        for service in [
            "curie-api",
            "curie-worker",
            "curie-dispatcher",
            "curie-channel-gateway",
            "curie-runner",
            "curie-ui",
        ] {
            let image = config["services"][service]["image"].as_str().unwrap_or("");
            if image.contains("ghcr.io/curie-eng/") && !image.contains(&resources.image_tag) {
                return Err(crate::exit::CliError::usage(format!(
                    "isolated override pins {service} to {image} and would disconnect --build from the candidate"
                ))
                .into());
            }
        }
    }
    Ok(())
}

/// Whether the compose file THIS run resolved substitutes the tags `--build`
/// writes (#1926). Produced by [`ensure_build_reaches_the_stack`] and carried
/// on [`LocalOpts::build`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BuildReach {
    /// The resolved compose names `${CURIE_...}` image variables, so the tags
    /// `--build` writes are the tags this stack runs.
    Substitutes,
    /// A local compose whose substitution could not be confirmed: it names no
    /// `${CURIE_...}` image variable, or it could not be read. The build still
    /// runs -- `-f` is the documented escape hatch -- but nothing here can
    /// promise the stack runs what was just built.
    Unconfirmed,
}

/// The tag `--build` writes and runs. Fixed rather than content-derived: the
/// flag means "build now", so a stale `dev` is an explicit choice rather than a
/// silent one, and a fixed name keeps `docker images` readable.
pub const SOURCE_IMAGE_TAG: &str = "dev";

/// The ghcr ref `--build` writes and the stack runs, for one published image.
///
/// Named once so `build_source_images` and `compose_model_env` cannot drift:
/// the tag a `--build` stack runs is the tag it just built (#1931). Isolation
/// passes `LocalResources.image_tag`; the default path passes [`SOURCE_IMAGE_TAG`].
pub fn source_image_ref(image: &str, tag: &str) -> String {
    image_ref(image, tag)
}

/// The ghcr ref for one published image at an arbitrary tag.
///
/// Split out of [`source_image_ref`] because #1925 needs the same construction
/// for a tag read off the RUNNING stack, not just the one `--build` writes.
pub fn image_ref(image: &str, tag: &str) -> String {
    format!("ghcr.io/curie-eng/{image}:{tag}")
}

/// Refuse `--build` when the compose file THIS run resolved cannot substitute
/// the tags `--build` writes (#1926).
///
/// The decisive axis is the build channel, not the cwd. A release-channel
/// binary resolves the published, version-pinned `compose.release.yaml`, in
/// which `compose/generate_release_compose.py` has already pinned every curie
/// image to the release version. `CURIE_BASE_TAG` and the `CURIE_*_IMAGE`
/// variables `compose_model_env` exports under `o.build` are inert against
/// that file, so the build would run and the stack would still start the
/// published images. A [`Resolved::Local`] compose (a `-f` override, or the
/// dev-channel `compose.dev.yaml`) keeps the substitutable `${...}` form and
/// is therefore accepted, returning the [`BuildReach`] the caller carries on
/// [`LocalOpts::build`] so the build's success line can say only what was
/// actually confirmed.
pub fn ensure_build_reaches_the_stack(resolved: &crate::artifacts::Resolved) -> Result<BuildReach> {
    match resolved {
        // A `-f` override can still point at a pinned compose (the cached
        // `compose.release.yaml` exists on any box that has run `local up`
        // once), which substitutes none of the built tags. This WARNS rather
        // than refuses on purpose: a hand-written compose may legitimately
        // hardcode the `:dev` tags with no `${CURIE_...}` reference at all, and
        // `-f` is the documented escape hatch out of the refusal below, so it
        // has to stay usable. A read failure is never a refusal or a warning
        // either -- compose itself reports a missing or unreadable file with a
        // better error than we can.
        crate::artifacts::Resolved::Local(path) => match std::fs::read_to_string(path) {
            Ok(contents) if contents.contains("${CURIE_") => Ok(BuildReach::Substitutes),
            Ok(_) => {
                crate::ui::ui().warn(&format!(
                    "{} names no ${{CURIE_...}} image variable, so the :{SOURCE_IMAGE_TAG} \
                     tags --build is about to write may not be the ones this stack runs. \
                     compose.dev.yaml from a source checkout does substitute them.",
                    path.display()
                ));
                Ok(BuildReach::Unconfirmed)
            }
            Err(_) => Ok(BuildReach::Unconfirmed),
        },
        crate::artifacts::Resolved::Fetch { url, .. } => Err(anyhow::Error::from(
            crate::exit::CliError::usage(format!(
                "--build cannot take effect on this run: it resolves the published, \
                 version-pinned compose at {url}, in which every curie image is pinned to \
                 the release version, so the :{SOURCE_IMAGE_TAG} tags --build writes would \
                 never be read and the stack would run the published images regardless. \
                 Pass -f compose.dev.yaml from a source checkout to run what --build builds, \
                 or install a source-built curie (see get-curie.sh)."
            ))
            // The alternative rides in BOTH the message and the fix, the same
            // deliberate redundancy `exit::unsupported` documents: `--json`
            // consumers read `fix`, while a bare `CliError` contributes only
            // its `Display` to the human presenter, so a fix-only alternative
            // would never reach stderr.
            .with_fix(
                "pass -f compose.dev.yaml from a source checkout so the stack substitutes the \
                 built tags, or install a source-built curie (see get-curie.sh)",
            ),
        )),
    }
}

/// One published image the dev stack can run, and where its source lives.
pub struct SourceImage {
    /// The ghcr repository name, matching `compose.dev.yaml`.
    pub image: &'static str,
    /// Dockerfile path, relative to the repo root.
    pub dockerfile: &'static str,
    /// The compose variable that points at this image, when it has its own.
    ///
    /// `None` means the image rides `CURIE_BASE_TAG` (the api, and the worker
    /// overlay's base). Everything else gets a variable of its own, because
    /// `CURIE_BASE_TAG` means "the platform images THIS caller built" and CI sets
    /// it while building only those two -- widening its reach made compose pull
    /// tags nothing had built and fail the stack with `manifest unknown`.
    pub env: Option<&'static str>,
}

/// The images `--build` builds for this invocation, in dependency-ish order.
///
/// Skips only what nothing can reach: a `--minimal` run starts no UI, and
/// building one is minutes of pnpm for a container that never starts.
///
/// The dispatcher is built ALWAYS, including without `--slack`, and that is not
/// symmetry for its own sake. The compose profile governs the long-running
/// dispatcher service, but `curie local message` runs a ONE-SHOT container from
/// the same image on every invocation (`message.rs`'s
/// `curie_channel_gateway.slack.enqueue_once`), outside any profile. Keying the build set on
/// profiles alone left the main dev-loop verb still failing with
/// `No module named curie_channel_gateway.slack.enqueue_once` -- observed, not theorised.
///
/// `curie-api` covers `curie-migrate` too: same image, and that one-shot is the
/// compose upgrade phase (`python -m curie_api.schema_compat upgrade`, #2300).
pub fn source_images(o: &LocalOpts) -> Vec<SourceImage> {
    source_images_for(o.minimal)
}

/// [`source_images`] keyed on the one flag it reads, so a caller that has no
/// `LocalOpts` -- the #1925 tag derivation, which must cover every image the
/// stack could be running regardless of this invocation's profile -- can ask for
/// the full set.
pub fn source_images_for(minimal: bool) -> Vec<SourceImage> {
    let mut images = vec![
        SourceImage {
            image: "curie-api",
            dockerfile: "apps/api/Dockerfile",
            env: None,
        },
        SourceImage {
            image: "curie-worker",
            dockerfile: "apps/worker/Dockerfile",
            env: None,
        },
        SourceImage {
            image: "curie-dispatcher",
            dockerfile: "apps/dispatcher/Dockerfile",
            env: Some("CURIE_DISPATCHER_IMAGE"),
        },
        // The one that decides whether the AGENT runs this checkout. The worker
        // spawns it per turn from CURIE_RUNNER_IMAGE, so leaving it out rebuilt
        // the platform and left the sandbox on the registry's runner -- which is
        // how a turn kept producing the OLD fake model's frames while every
        // other service was current.
        SourceImage {
            image: "curie-runner",
            dockerfile: "runner/Dockerfile",
            env: Some("CURIE_RUNNER_IMAGE"),
        },
    ];
    if !minimal {
        images.push(SourceImage {
            image: "curie-ui",
            dockerfile: "apps/ui/Dockerfile",
            env: Some("CURIE_UI_IMAGE"),
        });
    }
    images
}

/// The tag in an image reference, or None when it carries none.
///
/// Not a naive rsplit on ':'. A digest pin (`repo@sha256:...`) and a registry
/// host with a port (`localhost:5000/repo`) both contain a colon that is not a
/// tag separator, and reading either as one would pin a verb to a tag that does
/// not exist.
pub fn image_tag(image: &str) -> Option<&str> {
    let last_segment = image.rsplit('/').next().unwrap_or(image);
    if last_segment.contains('@') {
        return None;
    }
    last_segment.split_once(':').map(|(_, tag)| tag)
}

/// `docker ps -a` for the API container, by compose service label.
///
/// The API, deliberately, not the worker. The worker is `build:` in
/// `compose.dev.yaml` (an overlay over the published base), so its
/// `.Config.Image` is the compose-built `curie-curie-worker` with no tag at all
/// -- reading a tag there yields nothing useful, and reading `latest` off it
/// would pin the caller to the very image the override exists to avoid. The
/// API container's image IS `ghcr.io/curie-eng/curie-api:${CURIE_BASE_TAG}`, so
/// it carries the answer directly.
///
/// `-a`, not just the running set, because `up` is how an operator RESTARTS a
/// stopped stack and that is the moment the tag matters most: a `--build` stack
/// that was stopped (or whose api exited) still records its tag on the container,
/// and reading only running containers would hand that restart back to `:latest`.
/// `docker compose down` removes the containers, so a genuinely torn-down stack
/// matches nothing here and compose's published defaults stand, as they should.
/// Newest first, which is `docker ps`'s own ordering, so a superseded container
/// left behind by an earlier run never outvotes the current one.
fn api_ps_command(project: &str) -> OpsCommand {
    OpsCommand::new(
        "docker",
        vec![
            plain("ps"),
            plain("-a"),
            plain("--filter"),
            plain("label=com.docker.compose.service=curie-api"),
            plain("--filter"),
            plain(format!("label=com.docker.compose.project={project}")),
            plain("--format"),
            plain("{{.Names}}"),
        ],
    )
}

/// `docker inspect --format {{.Config.Image}} <container>`: the image reference
/// the running container was created from.
fn container_image_command(container: &str) -> OpsCommand {
    OpsCommand::new(
        "docker",
        vec![
            plain("inspect"),
            plain("--format"),
            plain("{{ .Config.Image }}"),
            plain(container),
        ],
    )
}

/// `docker image inspect <ref>` -- succeeds only if the image is present.
fn image_present_command(image: &str) -> OpsCommand {
    OpsCommand::new(
        "docker",
        vec![
            plain("image"),
            plain("inspect"),
            plain("--format"),
            plain("{{ .Id }}"),
            plain(image),
        ],
    )
}

async fn image_present_with<F, Fut>(image: &str, capture: &mut F) -> bool
where
    F: FnMut(OpsCommand) -> Fut,
    Fut: Future<Output = Result<(bool, String, String)>>,
{
    matches!(capture(image_present_command(image)).await, Ok((true, ..)))
}

/// Whether `image` exists in the local daemon. Best-effort: an unreadable
/// daemon reads as absent, which leaves compose's own default in force.
pub async fn image_present(image: &str) -> bool {
    let mut capture = |command: OpsCommand| async move { run_capture(&command).await };
    image_present_with(image, &mut capture).await
}

async fn running_stack_tag_with<F, Fut>(capture: &mut F, project: &str) -> Option<String>
where
    F: FnMut(OpsCommand) -> Fut,
    Fut: Future<Output = Result<(bool, String, String)>>,
{
    let (ok, stdout, _) = capture(api_ps_command(project)).await.ok()?;
    if !ok {
        return None;
    }
    let container = stdout.lines().map(str::trim).find(|l| !l.is_empty())?;
    let (ok, image, _) = capture(container_image_command(container)).await.ok()?;
    if !ok {
        return None;
    }
    image_tag(image.trim()).map(str::to_string)
}

/// The image tag the RUNNING local stack was created with, or None when nothing
/// is running or the answer is unreadable.
///
/// Derived rather than re-computed, because the tag is a property of the STACK
/// rather than of this invocation: compose substitutes `${CURIE_BASE_TAG:-latest}`
/// from each caller's own environment, so `local up --build` pins `:dev` for the
/// life of that one child process and every later verb resolves `:latest` again
/// unless it asks the stack what it is running (#1925).
///
/// Best-effort throughout: any unreadable step returns None and compose's
/// defaults stand, which is the behaviour that existed before #1915.
pub async fn running_stack_tag(project: &str) -> Option<String> {
    let mut capture = |command: OpsCommand| async move { run_capture(&command).await };
    running_stack_tag_with(&mut capture, project).await
}

async fn running_stack_image_with<F, Fut>(
    image: &str,
    capture: &mut F,
    project: &str,
) -> Option<String>
where
    F: FnMut(OpsCommand) -> Fut,
    Fut: Future<Output = Result<(bool, String, String)>>,
{
    let tag = running_stack_tag_with(capture, project).await?;
    let candidate = image_ref(image, &tag);
    image_present_with(&candidate, capture)
        .await
        .then_some(candidate)
}

/// The environment of `project`'s API container, or `None` when there is no
/// container. A container that exists but cannot be read is an error.
pub(crate) async fn api_container_env(project: &str) -> Result<Option<BTreeMap<String, String>>> {
    let read = |command: OpsCommand| async move {
        let (ok, stdout, stderr) = run_capture(&command).await?;
        if !ok {
            bail!("reading the local API container failed: {}", stderr.trim());
        }
        Ok(stdout)
    };
    let names = read(api_ps_command(project)).await?;
    let Some(container) = names.lines().map(str::trim).find(|line| !line.is_empty()) else {
        return Ok(None);
    };
    let args = ["inspect", "--format", "{{json .Config.Env}}", container];
    let raw = read(OpsCommand::new("docker", args.map(plain).to_vec())).await?;
    let entries: Vec<String> =
        serde_json::from_str(raw.trim()).context("decoding the local API container")?;
    Ok(Some(
        entries
            .iter()
            .filter_map(|entry| entry.split_once('='))
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect(),
    ))
}

/// Resolve `image` at the running local stack's tag when that candidate exists.
/// Best-effort: any unreadable probe leaves compose's own default in force.
pub(crate) async fn running_stack_image(image: &str, project: &str) -> Option<String> {
    let mut capture = |command: OpsCommand| async move { run_capture(&command).await };
    running_stack_image_with(image, &mut capture, project).await
}

/// The compose env pinning every image to `tag`, given which of the per-image
/// refs actually exist locally.
///
/// Pure, so the composition is unit-tested without a daemon. Two halves, both
/// load-bearing:
///
/// - `CURIE_BASE_TAG` is emitted unconditionally: the api container is running
///   at this tag, so that image exists by construction, and the worker overlay
///   was baked over the same base.
/// - Each image with a variable of its own is emitted ONLY when present, because
///   a tag that exists for the platform images need not exist for the rest. CI
///   runs the ladder with `CURIE_BASE_TAG=ci-local` while building its
///   dispatcher as `:latest`, so pointing that variable at `:ci-local` would ask
///   for an image nothing had built and fail the stack.
///
/// The bound: presence at the base tag is a proxy for "the stack is running
/// this", not a reading of it. Every path that writes these tags -- `--build`
/// and CI both -- tags the whole set together, so the proxy holds; a hand-mixed
/// invocation that ran the api at one tag and the dispatcher at another, while
/// leaving a stale image at the api's tag, would be pinned to the stale one.
/// Reading each service's own image instead is not uniformly available (the
/// runner is not a compose service at all -- it rides the worker's env), so that
/// is left to whoever needs it.
fn stack_image_env(tag: &str, present: &[String]) -> Vec<(String, String)> {
    let mut env = vec![("CURIE_BASE_TAG".to_string(), tag.to_string())];
    for image in source_images_for(false) {
        let Some(name) = image.env else { continue };
        let candidate = image_ref(image.image, tag);
        if present.iter().any(|p| p == &candidate) {
            env.push((name.to_string(), candidate));
        }
    }
    env
}

/// Fill [`LocalOpts::stack_image_env`] from the running stack, so this verb's
/// compose child recreates services onto the images the stack is ALREADY on
/// rather than silently re-resolving them to `:latest` (#1925).
///
/// A no-op under `--build`: that flag has just written the tag, so
/// `compose_model_env` uses what it built rather than what was running before.
pub async fn resolve_stack_image_env(o: &mut LocalOpts) {
    if o.build.is_some() {
        return;
    }
    let Some(tag) = running_stack_tag(o.project()).await else {
        return;
    };
    let mut present = Vec::new();
    for image in source_images_for(false) {
        if image.env.is_none() {
            continue;
        }
        let candidate = image_ref(image.image, &tag);
        if image_present(&candidate).await {
            present.push(candidate);
        }
    }
    o.stack_image_env = stack_image_env(&tag, &present);
    // Say it plainly rather than reverting quietly (#1925 AC3). `latest` is what
    // compose resolves to anyway, so announcing it would be noise on every
    // ordinary invocation; a non-default tag means this stack was built from a
    // checkout and the operator needs to know the verb is honouring that.
    if tag != DEFAULT_IMAGE_TAG {
        crate::ui::ui().note(&format!(
            "pinning this command to the images this stack is on (:{tag})"
        ));
    }
}

/// The tag compose falls back to for every `${...:-}` image variable. Named so
/// [`resolve_stack_image_env`] can tell "the stack is on the published images"
/// apart from "the stack is on something this checkout built".
const DEFAULT_IMAGE_TAG: &str = "latest";

pub struct LocalDownOpts {
    pub common: LocalOpts,
    /// Add `-v` to destroy volumes (throwaway).
    pub wipe: bool,
    /// Skip the interactive confirmation that `--wipe` otherwise requires.
    pub yes: bool,
}

pub struct LocalRebuildOpts {
    pub common: LocalOpts,
    /// The compose service to rebuild + recreate, e.g. `curie-worker`.
    pub service: String,
    /// Explicit provider model id to preserve from `local up`.
    pub model: Option<String>,
}

// ---------------------------------------------------------------------------
// Command builders (pure; unit-tested below)
// ---------------------------------------------------------------------------

/// `-p <project> -f <file>...` shared by every compose child.
fn compose_project_file_args(project: &str, files: &[String]) -> Vec<CmdArg> {
    let mut args = vec![plain("-p"), plain(project)];
    let files = if files.is_empty() {
        vec![DEFAULT_COMPOSE_FILE.to_string()]
    } else {
        files.to_vec()
    };
    for file in files {
        args.push(plain("-f"));
        args.push(plain(file));
    }
    args
}

/// `docker compose -p <project> -f <file>... <tail...>`.
fn compose(project: &str, files: &[String], tail: &[&str]) -> OpsCommand {
    let mut args = vec![plain("compose")];
    args.extend(compose_project_file_args(project, files));
    for t in tail {
        args.push(plain(*t));
    }
    OpsCommand::new("docker", args)
}

/// `docker compose --profile <core|full> [--profile local-model] [--profile slack] -f <file> up -d --wait`.
pub fn up_command(o: &LocalOpts) -> OpsCommand {
    up_command_with_model(o, None)
}

fn compose_profile_args(o: &LocalOpts) -> Vec<CmdArg> {
    let mut args = vec![plain("compose"), plain("--profile"), plain("core")];
    if !o.minimal {
        args.push(plain("--profile"));
        args.push(plain("ui"));
    }
    if o.observability {
        args.push(plain("--profile"));
        args.push(plain("observability"));
    }
    if o.rustfs_bundles {
        args.push(plain("--profile"));
        args.push(plain(crate::local_bundle_store::STORAGE_PROFILE));
    }
    if o.local_model.is_some() {
        args.push(plain("--profile"));
        args.push(plain("local-model"));
    }
    if o.slack {
        args.push(plain("--profile"));
        args.push(plain("slack"));
    }
    args
}

// `with_env` REPLACES the env vec, so both compose builders construct the
// model and OTel wiring once. `--local-model` and the credential-driven live
// injection are mutually exclusive: local-model carries its own live env
// (CURIE_FAKE_MODEL=0 + the ollama routing), so the parity injection only
// applies when no local model is requested.
fn compose_model_env(o: &LocalOpts, model: Option<&str>) -> Vec<(String, String)> {
    let mut env: Vec<(String, String)> = if let Some(model) = &o.local_model {
        vec![
            ("CURIE_FAKE_MODEL".into(), "0".into()),
            (
                "CURIE_MODEL_BASE_URL".into(),
                format!("http://ollama:{OLLAMA_PORT}"),
            ),
            ("CURIE_MODEL".into(), model.clone()),
            // Spawned runners join the dedicated, data-tier-free runner network
            // (#631). ollama is multi-homed onto it, so `--local-model` resolves
            // `ollama` by name without exposing postgres/valkey/rustfs.
            (
                "CURIE_DOCKER_NETWORK".into(),
                o.resources.docker_network.clone(),
            ),
        ]
    } else {
        // Delegate to `fake_model_env_override`, which discriminates on
        // `o.model_mode`: LiveFromCredential injects CURIE_FAKE_MODEL=0 so
        // compose goes live, matching `skill up`. FakePinnedDespiteCredential
        // and DefaultFake inject nothing, so compose's
        // `${CURIE_FAKE_MODEL:-1}` default stands for those two modes.
        let mut env: Vec<(String, String)> =
            fake_model_env_override(o.model_mode).into_iter().collect();
        if let Some(model) = model {
            env.push(("CURIE_MODEL".into(), model.to_string()));
        }
        env
    };
    // Delegate to `otel_endpoint_env_override`, the single source of truth for
    // suppressing collector and Langfuse endpoints when observability is off.
    // This sits AFTER the branch above, not inside it, because `--local-model`
    // does not fall through to the else arm.
    env.extend(otel_endpoint_env_override(!o.observability));
    env.extend(crate::local_bundle_store::compose_env(o.rustfs_bundles));
    env.extend(o.factory_env.iter().cloned());
    env.push(("COMPOSE_PROJECT_NAME".into(), o.resources.project.clone()));
    if !env.iter().any(|(k, _)| k == "CURIE_DOCKER_NETWORK") {
        env.push((
            "CURIE_DOCKER_NETWORK".into(),
            o.resources.docker_network.clone(),
        ));
    }
    // #1915: point every published image at what `--build` just built. Set here
    // rather than in `up` so `--dry-run` shows it, and so the one variable drives
    // api, migrate, worker, ui and dispatcher uniformly -- which is why the two
    // that were pinned to `latest` were changed to read it.
    if o.build.is_some() {
        // The two that ride the base tag (the api, and the worker overlay's
        // base), then one explicit reference per image that has its own variable.
        // Named outright rather than derived: CURIE_BASE_TAG means "the platform
        // images this caller built", and CI sets it while building only those
        // two, so anything else reading it goes looking for a tag nothing built.
        env.push(("CURIE_BASE_TAG".into(), o.resources.image_tag.clone()));
        for image in source_images(o) {
            if let Some(name) = image.env {
                env.push((
                    name.into(),
                    source_image_ref(image.image, &o.resources.image_tag),
                ));
            }
        }
    } else {
        // #1925: no `--build` on THIS invocation, but the stack may still be
        // running images a previous `--build` wrote. Carry them, so recreating a
        // service does not silently re-resolve every image back to `:latest` --
        // and with it the `depends_on` dependencies compose recreates alongside.
        // Empty when nothing is running, which leaves compose's defaults alone.
        env.extend(o.stack_image_env.iter().cloned());
    }
    env
}

fn up_command_with_model(o: &LocalOpts, model: Option<&str>) -> OpsCommand {
    let mut args = compose_profile_args(o);
    args.extend(compose_project_file_args(o.project(), o.files()));
    args.extend([plain("up"), plain("-d"), plain("--wait")]);
    // #1915: `curie-worker` is a compose-built OVERLAY over the published base.
    // Rebuilding the base is not enough -- without this, compose reuses the
    // overlay it baked over the PREVIOUS base, so the stack runs yesterday's
    // worker on today's base and nothing says so until a turn behaves like old
    // code. Only under `--build`: a plain `up` must stay a fast restart.
    if o.build.is_some() {
        args.push(plain("--build"));
    }
    let mut cmd = OpsCommand::new("docker", args);
    let env = compose_model_env(o, model);
    if !env.is_empty() {
        cmd = cmd.with_env(env);
    }
    cmd
}

/// `docker compose --profile <core|full> [--profile local-model] [--profile slack]
/// -f <file> up -d --build --force-recreate --no-deps <service>` (#714).
///
/// A targeted single-service rebuild -- e.g. picking up a code change to just
/// `curie-worker` -- carries the SAME env injection as `up_command`
/// (credential/model-mode parity, the core-profile OTel suppression). Without
/// it, a raw `docker compose up --no-deps <service>` silently reverts that one
/// service to compose's fake-model/dev-stub defaults, because compose's
/// `${VAR-default}` substitution reads the INVOKING shell's env, not whatever
/// the rest of the stack was already running with -- exactly the footgun that
/// cost a debugging session getting a real agent working locally. `--no-deps`
/// keeps the blast radius to the one named service; `--build` picks up a local
/// code change before recreating.
pub fn rebuild_command(o: &LocalOpts, service: &str, model: Option<&str>) -> OpsCommand {
    let mut args = compose_profile_args(o);
    args.extend(compose_project_file_args(o.project(), o.files()));
    args.extend([
        plain("up"),
        plain("-d"),
        plain("--build"),
        plain("--force-recreate"),
        plain("--no-deps"),
        plain(service),
    ]);
    let mut cmd = OpsCommand::new("docker", args);
    let env = compose_model_env(o, model);
    if !env.is_empty() {
        cmd = cmd.with_env(env);
    }
    cmd
}

/// Every compose profile `up` can activate. `down` passes all of them
/// unconditionally so it always tears down what any `up` could start -- most
/// importantly the `slack` dispatcher (`restart: unless-stopped`), which a bare
/// `down` leaves running after a forgot-to-disconnect where it keeps holding the
/// Socket Mode connection and posting placeholders into real Slack with no
/// backend (issue #233). These are deliberately independent of the `LocalOpts`
/// flags: a plain `local down` carries none of `--slack`/`--minimal`/
/// `--local-model`, so gating teardown on them would orphan exactly the
/// profile-only services this exists to reap. `storage` needs no entry:
/// `observability` includes its services.
const ALL_PROFILES: &[&str] = &[
    "core",
    "ui",
    "observability",
    "full",
    "local-model",
    "slack",
];

/// `docker compose --profile <all> -f <file> down` (keep volumes), or
/// `... down -v` with `--wipe` (destroy volumes). The profiles cover every
/// service `up` can start so `down` never orphans a profile-only container.
pub fn down_command(o: &LocalDownOpts) -> OpsCommand {
    let mut args = vec![plain("compose")];
    for p in ALL_PROFILES {
        args.push(plain("--profile"));
        args.push(plain(*p));
    }
    args.extend(compose_project_file_args(
        o.common.project(),
        o.common.files(),
    ));
    args.push(plain("down"));
    if o.wipe {
        args.push(plain("-v"));
    }
    OpsCommand::new("docker", args)
}

/// `docker compose -f <file> ps`.
pub fn status_command(o: &LocalOpts) -> OpsCommand {
    compose(o.project(), o.files(), &["ps"])
}

/// Whether the URL points at the default local deploy API.
fn uses_default_local_api(api_url: &str) -> bool {
    api_url.trim_end_matches('/') == crate::message::DEFAULT_LOCAL_API_URL
}

/// Format recovery for a local deploy that could not reach its API. The
/// compose output is deliberately an input so its state classification is
/// testable without Docker.
pub fn deploy_unreachable_hint(api_url: &str, compose_ps: Option<&str>) -> String {
    if !uses_default_local_api(api_url) {
        return format!(
            "the platform API at {api_url} is unreachable. Check that --api-url points to a reachable API, then re-run. If you meant to use the local stack, inspect it with `curie local status`."
        );
    }

    let lines: Vec<_> = compose_ps
        .unwrap_or_default()
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect();
    let rows = if lines
        .first()
        .is_some_and(|line| line.starts_with("NAME") && line.contains("STATUS"))
    {
        &lines[1..]
    } else {
        &lines[..]
    };

    if rows.iter().any(|line| {
        let status = line.to_ascii_lowercase();
        status.contains("(starting)") || status.contains("(health: starting)")
    }) {
        format!(
            "the platform API at {api_url} is unreachable because the local stack is still starting. Run `curie local status`, wait for the API to become healthy, then re-run."
        )
    } else if rows.is_empty() {
        format!(
            "the platform API at {api_url} is unreachable because no local services are running. Start them with `curie local up`, confirm with `curie local status`, then re-run."
        )
    } else {
        format!(
            "the platform API at {api_url} is unreachable although local services are present. Inspect them with `curie local status`, then re-run."
        )
    }
}

/// Attach a compose state aware recovery only after a local deploy's API
/// request has already failed as transient. The diagnostic itself is best
/// effort: a missing Docker binary must not hide the original API failure.
pub async fn with_deploy_unreachable_hint<T>(result: Result<T>, api_url: &str) -> Result<T> {
    match result {
        Err(err) if crate::exit::is_transient_reqwest(&err) => {
            if !uses_default_local_api(api_url) {
                return Err(crate::exit::operator_context(
                    err,
                    deploy_unreachable_hint(api_url, None),
                    None,
                ));
            }

            let cmd = OpsCommand::new(
                "docker",
                vec![plain("compose"), plain("-p"), plain("curie"), plain("ps")],
            );
            let hint = match run_capture(&cmd).await {
                Ok((true, out, _)) => deploy_unreachable_hint(api_url, Some(&out)),
                Ok((false, _, _)) | Err(_) => format!(
                    "the platform API at {api_url} is unreachable, and Curie could not read local compose state. Run `curie local status`, then re-run."
                ),
            };
            Err(crate::exit::operator_context(err, hint, None))
        }
        result => result,
    }
}

// ---------------------------------------------------------------------------
// Verb handlers
// ---------------------------------------------------------------------------

/// Output of `local up`: the dry-run plan, or the started dev stack's advertised
/// endpoints. Routes through `Ui::emit` so `--json` emits a JSON object instead
/// of empty stdout (#485): the real path formerly ended in `ui.kv`, which
/// suppresses under `--json`.
#[derive(Debug)]
pub enum LocalUpOutput {
    DryRun(crate::ui::DryRunPlan),
    Up {
        endpoints: Vec<(String, String)>,
        slack: bool,
    },
}

impl crate::ui::CliOutput for LocalUpOutput {
    fn to_json(&self) -> serde_json::Value {
        match self {
            LocalUpOutput::DryRun(plan) => plan.to_json(),
            LocalUpOutput::Up { endpoints, slack } => serde_json::json!({
                "status": "up",
                "endpoints": endpoints
                    .iter()
                    .map(|(name, url)| serde_json::json!({"name": name, "url": url}))
                    .collect::<Vec<_>>(),
                "slack": slack,
            }),
        }
    }

    fn render(&self, ui: &crate::ui::Ui) {
        match self {
            LocalUpOutput::DryRun(plan) => plan.render(ui),
            LocalUpOutput::Up { endpoints, slack } => {
                for (label, url) in endpoints {
                    ui.kv(label, &ui.url(url));
                }
                if *slack {
                    ui.note("Slack dispatcher started (Socket Mode; no host port).");
                }
                ui.note("Drive the local product loop (no Slack, no Kubernetes):");
                let api = endpoints
                    .iter()
                    .find(|(name, _)| name == "Curie API")
                    .map(|(_, url)| url.as_str())
                    .unwrap_or(crate::message::DEFAULT_LOCAL_API_URL);
                ui.note(&format!(
                    "  curie local deploy --plugin-dir <dir> --slack-channel <C...> --api-url {api}",
                ));
                ui.note("  curie local message \"<your question>\"");
            }
        }
    }
}

/// Attach every masked secret a stack-starting compose child needs: the model
/// credentials from [`apply_credential_plan`] and the install's own API key and
/// Postgres password (#3557), as `local_stack_keys` env pairs. `up` and
/// `rebuild` both go through here so a recreated service never starts on
/// different credentials than the rest of the stack (#853). `with_secret_env`
/// replaces, so this is the one place the list is assembled.
pub fn with_stack_secret_env(
    cmd: OpsCommand,
    model_credentials: Vec<(String, String)>,
    stack_env: Vec<(String, String)>,
) -> OpsCommand {
    let mut secret_env = model_credentials;
    secret_env.extend(stack_env);
    cmd.with_secret_env(secret_env)
}

/// The `local up` note naming where the install's API key lives. The key itself
/// is never printed, and the console never takes it: it signs in with a code
/// minted by `curie local console login`.
fn stack_key_note(path: &Path) -> String {
    format!(
        "This install's API key is the `api_key` field of {} (mode 0600). `curie local` \
         verbs send it to localhost automatically. To sign in to the console, run \
         `curie local console login --subject <you>` and paste the code it prints.",
        path.display()
    )
}

/// Resolve model credentials for a worker starting local verb. Private storage
/// follows the shell and precedes the optional bundle `.env` file. Values are
/// returned as masked `secret_env`, and every source contributes to the model
/// mode decision. Shared by `local up` and `local rebuild` so both paths keep
/// identical credential behavior.
pub fn apply_credential_plan(
    o: &mut LocalOpts,
    ui: &crate::ui::Ui,
) -> Result<Vec<(String, String)>> {
    let explicit_fake_model = std::env::var("CURIE_FAKE_MODEL")
        .ok()
        .filter(|value| !value.is_empty());
    let shell_has_credential = CREDENTIAL_ENV_VARS
        .iter()
        .any(|name| crate::commands::env_credential_present(name));
    // A saved provider credential is an implicit input. Do not even open
    // private storage when the operator explicitly selected the fake model or
    // a local model, because neither path can use that credential. An explicit
    // --env-file remains opt-in and retains its existing behavior below.
    let skip_private_store = o.local_model.is_some()
        || explicit_fake_model
            .as_deref()
            .is_some_and(fake_model_is_truthy);
    let mut resolved = if skip_private_store {
        Vec::new()
    } else {
        match crate::commands::load_model_credentials_from_secret_store() {
            Ok(credentials) => credentials,
            Err(error) => {
                ui.warn(&format!(
                    "Saved model credentials could not be read; continuing without them: {error}"
                ));
                Vec::new()
            }
        }
    };
    if let Some(path) = o.env_file.as_deref() {
        let parsed = crate::commands::parse_credential_env_file(path)?;
        let (from_file, model_mode) = resolve_env_file_up_plan(
            &parsed,
            &|name| {
                crate::commands::env_credential_present(name)
                    || resolved
                        .iter()
                        .any(|(resolved_name, _)| resolved_name == name)
            },
            explicit_fake_model.as_deref(),
            shell_has_credential || !resolved.is_empty(),
        );
        for (name, _) in &from_file {
            ui.note(&format!(
                "{name}: loaded from --env-file {} for this run",
                path.display()
            ));
        }
        resolved.extend(from_file);
        o.model_mode = model_mode;
    } else {
        o.model_mode = resolve_model_mode(
            explicit_fake_model.as_deref(),
            shell_has_credential || !resolved.is_empty(),
        );
    }
    Ok(resolved)
}

/// Build every image this run needs from THIS checkout, tagged [`SOURCE_IMAGE_TAG`].
///
/// The gap this closes: `curie update` refreshes the CLI and the runner image,
/// and nothing refreshed api, worker, ui or dispatcher -- so a contributor on a
/// feature branch ran a source-built CLI against whatever the registry last
/// published. The failures do not look like version skew: a serde error about a
/// missing field, or `No module named` from inside a container.
///
/// The channel guard's answer (#1926) arrives as `reach`, data produced by
/// [`ensure_build_reaches_the_stack`] at the resolve site, rather than as an
/// assumption made here: it is what decides whether the success line may claim
/// the stack below runs what was just built.
/// The `docker build` lines a `--build --dry-run` plan lists ahead of the
/// compose line (#1929). It walks [`source_images`] with the tag
/// [`build_source_images`] builds, so the plan names exactly the builds the
/// real run performs, each rendered as `build_image` announces it.
fn source_build_plan(o: &LocalOpts) -> Vec<String> {
    let tag = o.resources.image_tag.as_str();
    source_images(o)
        .iter()
        .map(|image| {
            crate::commands::build_image_command_line(
                image.dockerfile,
                &source_image_ref(image.image, tag),
            )
        })
        .collect()
}

async fn build_source_images(o: &LocalOpts, reach: BuildReach) -> Result<()> {
    let ui = crate::ui::ui();
    // Same checkout sentinel `curie build` uses: a release binary has nothing
    // to build. Keep the `--build`-specific error here rather than inside the
    // shared builder, which both verbs call.
    let root = crate::commands::find_repo_root().context(
        "not inside a curie source checkout. `--build` builds the stack's images from \
         source; a release binary runs the published images and has nothing to build.",
    )?;
    let images = source_images(o);
    let tag = o.resources.image_tag.as_str();
    ui.note(&format!(
        "building {} image(s) from {} as :{tag}",
        images.len(),
        root.display()
    ));
    for image in &images {
        let ref_ = source_image_ref(image.image, tag);
        crate::commands::build_image(image.dockerfile, &ref_).await?;
    }
    match reach {
        BuildReach::Substitutes => ui.success(&format!(
            "built {} image(s) as :{tag}; the stack below runs them",
            images.len()
        )),
        BuildReach::Unconfirmed => {
            ui.success(&format!("built {} image(s) as :{tag}", images.len()))
        }
    }
    Ok(())
}

pub async fn up(mut o: LocalOpts, model: Option<String>) -> Result<LocalUpOutput> {
    let ui = crate::ui::ui();
    // #749/ADR-0070: an opt-in bundle `.env` is the LOWEST-priority model
    // credential source, injected into the compose child as masked `secret_env`.
    let env_creds = apply_credential_plan(&mut o, ui)?;
    // #1925: before building the command, ask the running stack what images it
    // is on, so a plain `up` after an `up --build` does not silently re-resolve
    // every image back to `:latest`. A no-op under `--build` itself.
    resolve_stack_image_env(&mut o).await;
    // #3557: the install's own API key and Postgres password, generated on the
    // first `up` and reused after. `--dry-run` resolves them without writing.
    let stack = crate::local_stack_keys::resolve_for_up(o.project(), !o.dry_run).await?;
    if !o.dry_run {
        require_on_path("docker")?;
    }
    o.rustfs_bundles = crate::local_bundle_store::uses_rustfs(o.project(), o.dry_run).await?;
    o.factory_env = crate::local_factory::saved_compose_env(o.project(), o.dry_run).await?;
    let cmd = with_stack_secret_env(
        up_command_with_model(&o, model.as_deref()),
        env_creds,
        crate::local_stack_keys::compose_secret_env(&stack.credentials),
    );
    if o.dry_run {
        // The builds run before compose starts anything, so they lead the plan.
        let mut lines = if o.build.is_some() {
            source_build_plan(&o)
        } else {
            Vec::new()
        };
        lines.push(cmd.display());
        return Ok(LocalUpOutput::DryRun(crate::ui::DryRunPlan { lines }));
    }
    // #1915: build before compose starts anything, so a failed build never
    // leaves a half-source stack running. Streams its log like `curie build`.
    if let Some(reach) = o.build {
        build_source_images(&o, reach).await?;
    }
    // ADR 0093: `--local-model` never downloads its ~11.4 GB of assets
    // implicitly. Refuse before anything is brought up, unless the operator
    // asked for the fetch on this invocation.
    if let Some(model) = &o.local_model {
        if !o.pull_model {
            docker::preflight_local_model(
                crate::commands::DEFAULT_OLLAMA_IMAGE,
                &format!("{}_ollama_data", o.project()),
                model,
                &format!("curie local up --local-model {model} --pull-model"),
            )
            .await?;
        }
    }
    let cl = ui.checklist();
    run_step(&cl, "starting dev stack", "up", &cmd).await?;
    // `--local-model` is its own live path (routes to ollama); the resolved
    // credential parity note only applies when no local model was requested.
    if o.local_model.is_none() {
        match o.model_mode {
            ModelMode::LiveFromCredential => ui.note(
                "Running the LIVE model: a credential is available for this run (parity with `curie skill up`). Set CURIE_FAKE_MODEL=1 to force the offline fake model.",
            ),
            ModelMode::FakePinnedDespiteCredential => ui.warn(
                "Running the FAKE model despite an available credential: CURIE_FAKE_MODEL is pinned on. Unset it or set CURIE_FAKE_MODEL=0 to go live.",
            ),
            ModelMode::DefaultFake => ui.warn(
                "Running the fake model (no credential set). Provide a credential (ANTHROPIC_API_KEY / CLAUDE_CODE_OAUTH_TOKEN / CURIE_CREDENTIALS) or --local-model to go live.",
            ),
        }
    }
    ui.note(&stack_key_note(&stack.path));
    if o.rustfs_bundles {
        ui.note("Bundles use RustFS (rustfs_data volume), because this stack already keeps them there or CURIE_OBJECT_STORE=s3 is set. RustFS runs for them without the rest of the observability stack.");
    } else if o.observability {
        ui.note("Bundles use the local filesystem store at /var/lib/curie/bundles (curie_bundles volume); RustFS is running for Langfuse and optional S3-backed features.");
    } else {
        ui.note("Bundles use the local filesystem store at /var/lib/curie/bundles (curie_bundles volume). Pass --observability to also start RustFS, ClickHouse, Langfuse, and the OTel Collector.");
    }
    let endpoints =
        advertised_endpoints(&o.resources, o.minimal, o.observability, o.rustfs_bundles);
    Ok(LocalUpOutput::Up {
        endpoints,
        slack: o.slack,
    })
}

/// Output of `local rebuild`: the dry-run plan, or which service was rebuilt
/// and which model mode it came back up running (#714).
#[derive(Debug)]
pub enum LocalRebuildOutput {
    DryRun(crate::ui::DryRunPlan),
    Rebuilt {
        service: String,
        model_mode: ModelMode,
    },
}

impl crate::ui::CliOutput for LocalRebuildOutput {
    fn to_json(&self) -> serde_json::Value {
        match self {
            LocalRebuildOutput::DryRun(plan) => plan.to_json(),
            LocalRebuildOutput::Rebuilt {
                service,
                model_mode,
            } => serde_json::json!({
                "status": "rebuilt",
                "service": service,
                "model_mode": format!("{model_mode:?}"),
            }),
        }
    }

    fn render(&self, ui: &crate::ui::Ui) {
        match self {
            LocalRebuildOutput::DryRun(plan) => plan.render(ui),
            LocalRebuildOutput::Rebuilt {
                service,
                model_mode,
            } => {
                ui.note(&format!("Rebuilt and recreated `{service}`."));
                match model_mode {
                    ModelMode::LiveFromCredential => ui.note(
                        "Came back up on the LIVE model: a credential is available for this run.",
                    ),
                    ModelMode::FakePinnedDespiteCredential => ui.warn(
                        "Came back up on the FAKE model despite an available credential: CURIE_FAKE_MODEL is pinned on.",
                    ),
                    ModelMode::DefaultFake => ui.note(
                        "Came back up on the fake model (no credential available for this run).",
                    ),
                }
            }
        }
    }
}

/// `curie local rebuild <service>`: rebuild + recreate ONE compose service
/// (e.g. after a code change) without losing the stack's already-resolved
/// credential/model-mode wiring (#714) -- see `rebuild_command`'s doc comment
/// for the footgun this exists to close. Re-resolves `ModelMode` from THIS
/// invocation's inputs exactly as `local up` does -- the shell AND the same
/// opt-in `--env-file` (#853) -- rather than trying to read back whatever the
/// rest of the stack is currently running with (not generally recoverable from
/// outside the containers). So given the same shell and the same `--env-file`
/// the original `up` used, the rebuilt service comes back on the identical
/// model/credential wiring; drop `--env-file` on a stack that was brought up
/// with one and the rebuilt service silently reverts to compose's fake default,
/// which is exactly the regression #853 reports.
pub async fn rebuild(mut o: LocalRebuildOpts) -> Result<LocalRebuildOutput> {
    let ui = crate::ui::ui();
    // The same opt-in bundle `.env` plan `local up` applies: fold a file-only
    // credential into the model mode and inject it as masked `secret_env`, so
    // the resolved plan matches `up`'s for identical inputs (#853).
    let env_creds = apply_credential_plan(&mut o.common, ui)?;
    // #1925: same derivation as `up`. `rebuild` recreates ONE service against
    // the stack already running, so the tag that service comes back on must be
    // the stack's, not whatever this shell resolves.
    resolve_stack_image_env(&mut o.common).await;
    if !o.common.dry_run {
        require_on_path("docker")?;
    }
    o.common.rustfs_bundles =
        crate::local_bundle_store::uses_rustfs(o.common.project(), o.common.dry_run).await?;
    o.common.factory_env =
        crate::local_factory::saved_compose_env(o.common.project(), o.common.dry_run).await?;
    // #3557 under #853's rule: the recreated service must start on the same
    // install credentials the running stack uses. Those are the stored ones, or
    // none when the stack predates the store. Only `up` adopts CURIE_API_KEY or
    // generates, so a rebuild never changes what the stack runs on.
    let stack_env = crate::local_stack_keys::running_stack_secret_env(o.common.project())?;
    let cmd = with_stack_secret_env(
        rebuild_command(&o.common, &o.service, o.model.as_deref()),
        env_creds,
        stack_env,
    );
    if o.common.dry_run {
        return Ok(LocalRebuildOutput::DryRun(crate::ui::DryRunPlan {
            lines: vec![cmd.display()],
        }));
    }
    let cl = ui.checklist();
    run_step(&cl, &format!("rebuilding {}", o.service), "rebuild", &cmd).await?;
    Ok(LocalRebuildOutput::Rebuilt {
        service: o.service,
        model_mode: o.common.model_mode,
    })
}

/// Output of `local status`: the dry-run plan, or the `docker compose ps` rows.
/// `--json` emits `{"services":[...lines]}` rather than the empty stdout the
/// former `payload_plain` loop produced (#485).
#[derive(Debug)]
pub enum LocalStatusOutput {
    DryRun(crate::ui::DryRunPlan),
    Services { rows: Vec<String> },
}

impl crate::ui::CliOutput for LocalStatusOutput {
    fn to_json(&self) -> serde_json::Value {
        match self {
            LocalStatusOutput::DryRun(plan) => plan.to_json(),
            LocalStatusOutput::Services { rows } => serde_json::json!({"services": rows}),
        }
    }

    fn render(&self, ui: &crate::ui::Ui) {
        match self {
            LocalStatusOutput::DryRun(plan) => plan.render(ui),
            LocalStatusOutput::Services { rows } => {
                for line in rows {
                    ui.payload_plain(line);
                }
            }
        }
    }
}

pub async fn status(o: LocalOpts) -> Result<LocalStatusOutput> {
    let ui = crate::ui::ui();
    let cmd = status_command(&o);
    if o.dry_run {
        return Ok(LocalStatusOutput::DryRun(crate::ui::DryRunPlan {
            lines: vec![cmd.display()],
        }));
    }
    require_on_path("docker")?;
    // The service table and claim gate are independent read-only probes. Keep
    // the additive diagnosis on stderr so LocalStatusOutput remains unchanged.
    let (status_read, claim_state) = tokio::join!(
        run_capture(&cmd),
        crate::worker_claims::observe_local(o.project(), o.files()),
    );
    let (ok, out, err) = status_read?;
    ui.note(&claim_state.status_diagnosis());
    if !ok {
        for line in err.lines() {
            ui.plumbing(line);
        }
        let reason = err
            .lines()
            .rev()
            .map(str::trim)
            .find(|l| !l.is_empty())
            .unwrap_or("command failed");
        ui.failure(&format!("`docker compose ps` failed: {reason}"));
        bail!("`docker compose ps` exited nonzero");
    }
    Ok(LocalStatusOutput::Services {
        rows: out.lines().map(str::to_string).collect(),
    })
}

/// Output of `local down`: the dry-run plan, an operator abort, or the stopped
/// stack. `--json` emits a JSON object; the real path formerly ended in
/// `ui.payload` (suppressed under `--json`, #485).
#[derive(Debug)]
pub enum LocalDownOutput {
    DryRun(crate::ui::DryRunPlan),
    Aborted,
    Down { volumes_wiped: bool, reaped: usize },
}

impl crate::ui::CliOutput for LocalDownOutput {
    fn to_json(&self) -> serde_json::Value {
        match self {
            LocalDownOutput::DryRun(plan) => plan.to_json(),
            LocalDownOutput::Aborted => serde_json::json!({"stopped": false, "aborted": true}),
            LocalDownOutput::Down {
                volumes_wiped,
                reaped,
            } => serde_json::json!({
                "stopped": true,
                "volumes_wiped": volumes_wiped,
                "runners_reaped": reaped,
            }),
        }
    }

    fn render(&self, ui: &crate::ui::Ui) {
        match self {
            LocalDownOutput::DryRun(plan) => plan.render(ui),
            LocalDownOutput::Aborted => ui.note("aborted"),
            LocalDownOutput::Down {
                volumes_wiped,
                reaped,
            } => {
                if *reaped > 0 {
                    ui.note(&format!("removed {reaped} runner container(s)"));
                }
                if *volumes_wiped {
                    ui.payload("dev stack stopped; volumes wiped");
                } else {
                    ui.payload("dev stack stopped");
                    ui.note("volumes kept (fast restart with `curie local up`)");
                }
            }
        }
    }
}

/// Project-owned connectors and credential volumes are discoverable from any directory.
pub fn connector_teardown_plan_for_down(project: &str) -> Vec<docker::ConnectorTeardownStep> {
    docker::connector_teardown_plan(project, None)
}

pub async fn down(o: LocalDownOpts) -> Result<LocalDownOutput> {
    let ui = crate::ui::ui();
    let cmd = down_command(&o);
    let teardown = connector_teardown_plan_for_down(o.common.project());
    if o.common.dry_run {
        let lines = vec![
            format!(
                "docker rm -f -v $(docker ps -a --filter label={} --filter network={} -q)",
                docker::SANDBOX_LABEL,
                o.common.resources.docker_network
            ),
            format!(
                "docker rm -f $(docker ps -a -q --filter label={} --filter label={})",
                docker::CONNECTOR_COMPONENT_LABEL,
                docker::connector_project_label(o.common.project())
            ),
            cmd.display(),
            format!(
                "reap claim input helpers and orphaned volumes with label={} and label={}={} after validating claim and attempt ownership",
                docker::SANDBOX_LABEL,
                docker::SANDBOX_STACK_LABEL_KEY,
                o.common.resources.docker_network
            ),
        ];
        return Ok(LocalDownOutput::DryRun(crate::ui::DryRunPlan { lines }));
    }
    if o.wipe {
        ui.warn(&format!(
            "this destroys all volumes for the '{}' dev stack (Postgres, ClickHouse, RustFS, Valkey data)",
            o.common.file()
        ));
        if !o.yes
            && !crate::ops::confirm(&format!(
                "This destroys all volumes for the '{}' dev stack (Postgres, ClickHouse, RustFS, Valkey data). Continue? [y/N] ",
                o.common.file()
            ))?
        {
            return Ok(LocalDownOutput::Aborted);
        }
    }
    require_on_path("docker")?;
    let cl = ui.checklist();
    let label = if o.wipe {
        "stopping stack and wiping volumes"
    } else {
        "stopping stack"
    };
    let report = docker::reap_filtered(&[
        ("label", docker::SANDBOX_LABEL),
        ("network", o.common.resources.docker_network.as_str()),
    ])
    .await;
    for problem in docker::run_connector_teardown(&teardown).await {
        ui.warn(&problem);
    }
    let mut problems = Vec::new();
    if let Some(err) = report.error {
        let still = if report.still_present.is_empty() {
            "unknown".to_string()
        } else {
            report.still_present.join(", ")
        };
        problems.push(format!(
            "reaping runner containers did not complete cleanly: {err}. Containers still present: {still}"
        ));
    }
    match run_step(&cl, label, "stopped", &cmd).await {
        Ok(_) => {
            // The GitHub App key went with the volumes.
            if o.wipe {
                if let Err(err) = crate::local_factory::save_settings(o.common.project(), None) {
                    problems.push(format!("{err:#}"));
                }
            }
            if let Err(err) =
                docker::cleanup_stack_claim_inputs(&o.common.resources.docker_network).await
            {
                problems.push(err.to_string());
            }
        }
        Err(err) => problems.push(format!("stack teardown failed: {err}")),
    }
    if !problems.is_empty() {
        bail!(
            "local teardown did not complete cleanly: {}",
            problems.join("; ")
        );
    }
    Ok(LocalDownOutput::Down {
        volumes_wiped: o.wipe,
        reaped: report.removed,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_guard_accepts_a_local_compose_whether_or_not_it_substitutes() {
        let dir = tempfile::tempdir().expect("create compose fixture directory");
        let substitutes = dir.path().join("compose.dev.yaml");
        std::fs::write(
            &substitutes,
            "services:\n  api:\n    image: ghcr.io/curie-eng/curie-api:${CURIE_BASE_TAG}\n",
        )
        .expect("write substitutable compose");
        let pinned = dir.path().join("compose.release.yaml");
        std::fs::write(
            &pinned,
            "services:\n  api:\n    image: ghcr.io/curie-eng/curie-api:9.9.9\n",
        )
        .expect("write pinned compose");

        // Both accept: the pinned one only warns, because `-f` is the escape
        // hatch and a hand-written compose may hardcode the `:dev` tags. The
        // warning itself goes through the process-global `ui`, which these
        // tests cannot capture, so only the `Ok` is asserted.
        assert_eq!(
            ensure_build_reaches_the_stack(&crate::artifacts::Resolved::Local(substitutes))
                .expect("a compose that substitutes ${CURIE_...} must pass with no warning"),
            BuildReach::Substitutes,
            "a compose that substitutes ${{CURIE_...}} reaches the stack"
        );
        assert_eq!(
            ensure_build_reaches_the_stack(&crate::artifacts::Resolved::Local(pinned))
                .expect("a pinned -f compose warns but must never be refused"),
            BuildReach::Unconfirmed,
            "a pinned -f compose cannot confirm it runs the built tags"
        );
        assert_eq!(
            ensure_build_reaches_the_stack(&crate::artifacts::Resolved::Local(
                dir.path().join("absent.yaml")
            ))
            .expect("an unreadable compose is compose's error to report, not a refusal"),
            BuildReach::Unconfirmed,
            "an unreadable compose cannot confirm it runs the built tags"
        );
    }

    #[test]
    fn build_guard_rejects_a_fetched_release_compose_as_usage() {
        let resolved = crate::artifacts::Resolved::Fetch {
            url: "https://github.com/curie-eng/curie/releases/download/v9.9.9/compose.release.yaml"
                .into(),
            cache_path: std::path::PathBuf::from("/tmp/compose.release.yaml"),
        };
        let err = ensure_build_reaches_the_stack(&resolved)
            .expect_err("a version-pinned release compose cannot read the built tags");
        assert_eq!(
            crate::exit::classify(&err).0,
            crate::exit::ExitClass::Usage,
            "the refusal is a deterministic input error, not a runtime failure"
        );
        let shown = format!("{err:#}");
        assert!(
            shown.contains("--build") && shown.contains("compose.release.yaml"),
            "the message must name the flag and the real reason: {shown}"
        );
        assert!(
            shown.contains("compose.dev.yaml"),
            "the message must name the escape hatch: {shown}"
        );
    }

    struct DeployDiagnosisEnvRestore {
        path: Option<std::ffi::OsString>,
        log: Option<std::ffi::OsString>,
        output: Option<std::ffi::OsString>,
        fail: Option<std::ffi::OsString>,
    }

    impl Drop for DeployDiagnosisEnvRestore {
        fn drop(&mut self) {
            for (name, previous) in [
                ("PATH", &self.path),
                ("CURIE_TEST_DOCKER_LOG", &self.log),
                ("CURIE_TEST_DOCKER_OUTPUT", &self.output),
                ("CURIE_TEST_DOCKER_FAIL", &self.fail),
            ] {
                match previous {
                    Some(value) => std::env::set_var(name, value),
                    None => std::env::remove_var(name),
                }
            }
        }
    }

    fn install_recording_docker(
        tools: &std::path::Path,
        log: &std::path::Path,
    ) -> DeployDiagnosisEnvRestore {
        let docker = tools.join("docker");
        std::fs::write(
            &docker,
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$CURIE_TEST_DOCKER_LOG\"\n\
             if [ \"$*\" = 'compose -p curie ps' ]; then\n\
               if [ \"$CURIE_TEST_DOCKER_FAIL\" = '1' ]; then exit 91; fi\n\
               printf '%s\\n' \"$CURIE_TEST_DOCKER_OUTPUT\"\n\
               exit 0\n\
             fi\n\
             exit 91\n",
        )
        .expect("write fake docker executable");
        use std::os::unix::fs::PermissionsExt;
        let mut permissions = std::fs::metadata(&docker)
            .expect("read fake docker metadata")
            .permissions();
        permissions.set_mode(0o755);
        std::fs::set_permissions(&docker, permissions)
            .expect("make fake docker executable runnable");
        install_recording_docker_env(tools, log)
    }

    /// The PATH/env half of [`install_recording_docker`], shared with the #1925
    /// stub so both install the same restore guard.
    fn install_recording_docker_env(
        tools: &std::path::Path,
        log: &std::path::Path,
    ) -> DeployDiagnosisEnvRestore {
        let restore = DeployDiagnosisEnvRestore {
            path: std::env::var_os("PATH"),
            log: std::env::var_os("CURIE_TEST_DOCKER_LOG"),
            output: std::env::var_os("CURIE_TEST_DOCKER_OUTPUT"),
            fail: std::env::var_os("CURIE_TEST_DOCKER_FAIL"),
        };
        let mut path = vec![tools.to_path_buf()];
        path.extend(std::env::split_paths(
            &std::env::var_os("PATH").unwrap_or_default(),
        ));
        std::env::set_var("PATH", std::env::join_paths(path).expect("join test PATH"));
        std::env::set_var("CURIE_TEST_DOCKER_LOG", log);
        restore
    }

    fn opts(file: &str) -> LocalOpts {
        LocalOpts::for_file(file)
    }

    fn opts_with_local_model(file: &str, model: &str) -> LocalOpts {
        let mut o = LocalOpts::for_file(file);
        o.local_model = Some(model.into());
        o
    }

    /// Every `--profile` token `up` can emit across all flag combinations,
    /// derived from `up_command` itself so a newly added up profile that `down`
    /// forgets fails `down_passes_every_up_profile` instead of silently
    /// orphaning that service. `--minimal` swaps `full`->`core`, so both modes
    /// are sampled with `--slack` and `--local-model` on.
    fn up_activatable_profiles() -> std::collections::BTreeSet<String> {
        let mut profiles = std::collections::BTreeSet::new();
        for (minimal, observability) in [(false, false), (true, false), (false, true), (true, true)]
        {
            let mut o = opts_with_local_model(DEFAULT_COMPOSE_FILE, "qwen3:4b");
            o.minimal = minimal;
            o.observability = observability;
            o.slack = true;
            let display = up_command(&o).display();
            let mut tokens = display.split_whitespace().peekable();
            while let Some(tok) = tokens.next() {
                if tok == "--profile" {
                    if let Some(p) = tokens.next() {
                        profiles.insert(p.to_string());
                    }
                }
            }
        }
        profiles
    }

    fn read_compose(name: &str) -> String {
        std::fs::read_to_string(format!("{}/../{}", env!("CARGO_MANIFEST_DIR"), name))
            .unwrap_or_else(|e| panic!("read {name}: {e}"))
    }

    #[test]
    fn up_uses_detached_wait() {
        let cmd = up_command(&opts(DEFAULT_COMPOSE_FILE));
        assert_eq!(
            cmd.display(),
            "COMPOSE_PROJECT_NAME=curie CURIE_DOCKER_NETWORK=curie_runner CURIE_WORKER_OTEL_EXPORTER_OTLP_ENDPOINT= LANGFUSE_HOST= OTEL_EXPORTER_OTLP_ENDPOINT= docker compose --profile core --profile ui -p curie -f compose.dev.yaml up -d --wait"
        );
    }

    #[test]
    fn up_observability_adds_observability_profile() {
        let mut o = opts(DEFAULT_COMPOSE_FILE);
        o.observability = true;
        let cmd = up_command(&o);
        assert_eq!(
            cmd.display(),
            "COMPOSE_PROJECT_NAME=curie CURIE_DOCKER_NETWORK=curie_runner docker compose --profile core --profile ui --profile observability -p curie -f compose.dev.yaml up -d --wait"
        );
    }

    #[test]
    fn up_minimal_with_observability_omits_ui_profile() {
        let mut o = opts(DEFAULT_COMPOSE_FILE);
        o.minimal = true;
        o.observability = true;
        let cmd = up_command(&o);
        assert_eq!(
            cmd.display(),
            "COMPOSE_PROJECT_NAME=curie CURIE_DOCKER_NETWORK=curie_runner docker compose --profile core --profile observability -p curie -f compose.dev.yaml up -d --wait"
        );
    }

    #[test]
    fn up_command_always_pins_compose_project() {
        let cmd = up_command(&opts(DEFAULT_COMPOSE_FILE));
        let display = cmd.display();
        assert!(
            display.contains("-p curie"),
            "every local up must pass -p curie rather than deriving the project from cwd: {display}"
        );
        assert!(
            cmd.env
                .contains(&(String::from("COMPOSE_PROJECT_NAME"), String::from("curie"))),
            "every local up must inject COMPOSE_PROJECT_NAME=curie; env={:?}",
            cmd.env
        );
    }

    #[test]
    fn up_local_model_uses_profile_and_env() {
        let cmd = up_command(&opts_with_local_model(DEFAULT_COMPOSE_FILE, "qwen3:4b"));
        let display = cmd.display();
        assert!(display.contains("--profile core --profile ui"), "{display}");
        assert!(display.contains("--profile local-model"), "{display}");
        assert!(display.contains("up -d --wait"), "{display}");
        assert!(cmd
            .env
            .contains(&(String::from("CURIE_FAKE_MODEL"), String::from("0"))));
        assert!(cmd.env.contains(&(
            String::from("CURIE_MODEL_BASE_URL"),
            String::from("http://ollama:11434"),
        )));
        assert!(cmd
            .env
            .contains(&(String::from("CURIE_MODEL"), String::from("qwen3:4b"))));
        assert!(cmd.env.contains(&(
            String::from("CURIE_DOCKER_NETWORK"),
            String::from("curie_runner"),
        )));
        assert!(cmd
            .env
            .contains(&(String::from("COMPOSE_PROJECT_NAME"), String::from("curie"),)));
    }

    /// `--minimal` starts the `core` profile, which has no otel-collector, so
    /// `up` must hand compose an EMPTY endpoint. Compose's `${VAR-default}` form
    /// substitutes only when the var is unset, so the empty value suppresses the
    /// default instead of pointing every spawned runner at a host that never
    /// resolves (each span then eats ~7s of synchronous export retry).
    #[test]
    fn up_minimal_suppresses_otel_endpoint() {
        let mut o = opts(DEFAULT_COMPOSE_FILE);
        o.minimal = true;
        let cmd = up_command(&o);
        assert!(
            cmd.env
                .contains(&(String::from("OTEL_EXPORTER_OTLP_ENDPOINT"), String::new(),)),
            "--minimal must pass an empty OTEL_EXPORTER_OTLP_ENDPOINT; env={:?}",
            cmd.env
        );
    }

    /// The `--local-model` arm of `up_command`'s env build does not fall through
    /// to the else, so the suppression has to sit outside both arms. This is the
    /// combination that regresses if it ever moves back inside one.
    #[test]
    fn up_minimal_suppresses_otel_endpoint_with_local_model() {
        let mut o = opts_with_local_model(DEFAULT_COMPOSE_FILE, "qwen3:4b");
        o.minimal = true;
        let cmd = up_command(&o);
        assert!(
            cmd.env
                .contains(&(String::from("OTEL_EXPORTER_OTLP_ENDPOINT"), String::new(),)),
            "--minimal --local-model must pass an empty OTEL_EXPORTER_OTLP_ENDPOINT; env={:?}",
            cmd.env
        );
        // The local-model wiring must survive the suppression.
        assert!(cmd
            .env
            .contains(&(String::from("CURIE_MODEL"), String::from("qwen3:4b"))));
    }

    /// `--observability` starts the `full` profile (including otel-collector
    /// and langfuse-web), so it must NOT suppress their endpoints; the default
    /// lightweight `up` (`core` + `ui`) DOES suppress them.
    #[test]
    fn up_observability_does_not_suppress_otel_endpoint() {
        for mut o in [
            opts(DEFAULT_COMPOSE_FILE),
            opts_with_local_model(DEFAULT_COMPOSE_FILE, "qwen3:4b"),
        ] {
            o.observability = true;
            let cmd = up_command(&o);
            assert!(
                !cmd.env
                    .iter()
                    .any(|(k, _)| k == "OTEL_EXPORTER_OTLP_ENDPOINT" || k == "LANGFUSE_HOST"),
                "an --observability up must leave compose's endpoint defaults alone; env={:?}",
                cmd.env
            );
        }
    }

    #[test]
    fn up_default_suppresses_otel_and_langfuse_endpoints() {
        let cmd = up_command(&opts(DEFAULT_COMPOSE_FILE));
        assert!(
            cmd.env
                .contains(&(String::from("OTEL_EXPORTER_OTLP_ENDPOINT"), String::new())),
            "default lightweight up must blank OTEL_EXPORTER_OTLP_ENDPOINT; env={:?}",
            cmd.env
        );
        assert!(
            cmd.env
                .contains(&(String::from("LANGFUSE_HOST"), String::new())),
            "default lightweight up must blank LANGFUSE_HOST; env={:?}",
            cmd.env
        );
    }

    /// #714: the argv shape is `up -d --build --force-recreate --no-deps
    /// <service>` (not `up_command`'s `up -d --wait`), and the named service
    /// lands as the final token.
    #[test]
    fn rebuild_command_targets_one_service() {
        let cmd = rebuild_command(&opts(DEFAULT_COMPOSE_FILE), "curie-worker", None);
        let display = cmd.display();
        assert!(display.contains("up -d --build --force-recreate --no-deps curie-worker"));
        assert!(!display.contains("--wait"));
    }

    /// #714: the whole point -- a credential in the shell must still flip
    /// CURIE_FAKE_MODEL=0 on a targeted rebuild, exactly like `local up`,
    /// instead of the rebuilt service silently reverting to compose's fake
    /// default.
    /// The tag derivation reads a reference, not a naive rsplit on ':'. A digest
    /// pin and a registry host with a port both carry a colon that is not a tag
    /// separator, and reading either as one pins a verb to a tag nothing built.
    #[test]
    fn an_image_reference_yields_its_tag() {
        assert_eq!(image_tag("ghcr.io/curie-eng/curie-worker:dev"), Some("dev"));
        assert_eq!(
            image_tag("ghcr.io/curie-eng/curie-worker:latest"),
            Some("latest")
        );
        assert_eq!(image_tag("ghcr.io/curie-eng/curie-worker@sha256:abc"), None);
        assert_eq!(image_tag("localhost:5000/curie-worker"), None);
        assert_eq!(image_tag("localhost:5000/curie-worker:dev"), Some("dev"));
    }

    /// `CURIE_BASE_TAG` rides the running api container unconditionally; the
    /// per-image variables only when that exact ref exists locally. Both halves
    /// matter: without the first the stack reverts to `:latest`, and without the
    /// second CI's `ci-local` base tag would point `CURIE_DISPATCHER_IMAGE` at an
    /// image nothing built and fail the stack with `manifest unknown`.
    #[test]
    fn stack_image_env_emits_the_base_tag_and_only_the_images_that_exist() {
        let present = vec![image_ref("curie-dispatcher", "dev")];
        let env = stack_image_env("dev", &present);

        assert!(
            env.contains(&("CURIE_BASE_TAG".into(), "dev".into())),
            "{env:?}"
        );
        assert!(
            env.contains(&(
                "CURIE_DISPATCHER_IMAGE".into(),
                "ghcr.io/curie-eng/curie-dispatcher:dev".into()
            )),
            "{env:?}"
        );
        for absent in ["CURIE_RUNNER_IMAGE", "CURIE_UI_IMAGE"] {
            assert!(
                !env.iter().any(|(k, _)| k == absent),
                "{absent} was emitted for an image that is not present: {env:?}"
            );
        }
    }

    /// The derivation covers every image the stack could be running, including
    /// the UI a `--minimal` run skips building -- the profile of THIS invocation
    /// says nothing about what the stack already has.
    #[test]
    fn stack_image_env_covers_the_ui_a_minimal_run_would_skip() {
        let present: Vec<String> = source_images_for(false)
            .iter()
            .filter_map(|i| i.env.map(|_| image_ref(i.image, "dev")))
            .collect();
        let env = stack_image_env("dev", &present);

        assert!(
            env.contains(&(
                "CURIE_UI_IMAGE".into(),
                "ghcr.io/curie-eng/curie-ui:dev".into()
            )),
            "{env:?}"
        );
    }

    /// `--build` writes the tag on this invocation, so it wins over whatever the
    /// stack was running before -- otherwise a rebuild-from-source would come
    /// back on the images it just replaced.
    #[test]
    fn build_supersedes_the_running_stack_tag() {
        let mut o = opts(DEFAULT_COMPOSE_FILE);
        o.build = Some(BuildReach::Substitutes);
        o.stack_image_env = stack_image_env("stale", &[image_ref("curie-runner", "stale")]);
        let env = compose_model_env(&o, None);

        assert!(
            env.contains(&("CURIE_BASE_TAG".into(), SOURCE_IMAGE_TAG.into())),
            "{env:?}"
        );
        assert!(
            !env.iter().any(|(_, v)| v.contains(":stale")),
            "a --build run carried the PREVIOUS stack's tag: {env:?}"
        );
    }

    /// Anti-drift guard (#1925), the tag-env twin of
    /// `rebuild_command_carries_live_model_parity`.
    ///
    /// Every verb that emits a compose child recreating a service must carry the
    /// image env the running stack is on. A verb that drops it emits no
    /// `CURIE_BASE_TAG`, compose re-resolves every `image:` back to `:latest`,
    /// and the stack -- plus the `depends_on` dependencies compose recreates
    /// alongside -- silently stops running the checkout. Asserting that the
    /// derivation helper returns a tag is not enough; the assertion has to be on
    /// the env the compose child actually receives, which is what this walks.
    #[test]
    fn every_recreating_verb_carries_the_running_stack_image_env() {
        let derived = stack_image_env(
            "dev",
            &source_images_for(false)
                .iter()
                .filter_map(|i| i.env.map(|_| image_ref(i.image, "dev")))
                .collect::<Vec<_>>(),
        );

        let mut o = opts(DEFAULT_COMPOSE_FILE);
        o.slack = true;
        o.stack_image_env = derived.clone();

        let comms = |disconnect: bool| crate::comms::LocalCommsOpts {
            project: COMPOSE_PROJECT.into(),
            files: vec![DEFAULT_COMPOSE_FILE.into()],
            stub_port: crate::message::DEFAULT_LOCAL_STUB_PORT,
            dry_run: false,
            app_token: if disconnect {
                String::new()
            } else {
                "xapp-1".into()
            },
            bot_token: if disconnect {
                String::new()
            } else {
                "xoxb-1".into()
            },
            disconnect,
            model_mode: ModelMode::DefaultFake,
            model_credentials: vec![],
            model: None,
            minimal: false,
            observability: false,
            stack_image_env: derived.clone(),
            stack_secret_env: Vec::new(),
            rustfs_bundles: false,
            factory_env: Vec::new(),
        };

        // Each entry is one verb and the compose child it emits that RECREATES
        // services. `comms --disconnect` contributes its worker `up`, not its
        // `stop`, which recreates nothing.
        let verbs: Vec<(&str, OpsCommand)> = vec![
            ("local up", up_command(&o)),
            ("local rebuild", rebuild_command(&o, "curie-api", None)),
            (
                "local comms connect",
                crate::comms::local_connect_commands(&comms(false))
                    .pop()
                    .expect("connect emits a compose child"),
            ),
            (
                "local comms --disconnect",
                crate::comms::local_disconnect_commands(&comms(true))
                    .pop()
                    .expect("disconnect emits a worker compose child"),
            ),
        ];

        for (verb, cmd) in verbs {
            for entry in &derived {
                assert!(
                    cmd.env.contains(entry),
                    "`curie {verb}` dropped {}={} from its compose child; compose will \
                     re-resolve that image back to `:latest` and silently recreate the \
                     service. env={:?}",
                    entry.0,
                    entry.1,
                    cmd.env
                );
            }
        }
    }

    #[test]
    fn rebuild_command_carries_live_model_parity() {
        let mut o = opts(DEFAULT_COMPOSE_FILE);
        o.model_mode = ModelMode::LiveFromCredential;
        let cmd = rebuild_command(&o, "curie-worker", None);
        assert!(cmd
            .env
            .contains(&(String::from("CURIE_FAKE_MODEL"), String::from("0"))));
    }

    #[test]
    fn rebuild_command_carries_explicit_model_parity() {
        let mut o = opts(DEFAULT_COMPOSE_FILE);
        o.model_mode = ModelMode::LiveFromCredential;
        let up = up_command_with_model(&o, Some("z-ai/glm-5.2"));
        let rebuilt = rebuild_command(&o, "curie-worker", Some("z-ai/glm-5.2"));

        assert_eq!(up.env, rebuilt.env, "rebuild model env drifted from up");
        assert!(rebuilt
            .env
            .contains(&(String::from("CURIE_MODEL"), String::from("z-ai/glm-5.2"))));
    }

    #[test]
    fn rebuild_command_default_fake_injects_nothing() {
        let cmd = rebuild_command(&opts(DEFAULT_COMPOSE_FILE), "curie-worker", None);
        assert!(
            !cmd.env.iter().any(|(k, _)| k == "CURIE_FAKE_MODEL"),
            "default-fake must not inject CURIE_FAKE_MODEL; env={:?}",
            cmd.env
        );
        assert!(
            cmd.env
                .contains(&(String::from("COMPOSE_PROJECT_NAME"), String::from("curie"))),
            "env={:?}",
            cmd.env
        );
    }

    #[test]
    fn rebuild_command_carries_local_model_wiring() {
        let cmd = rebuild_command(
            &opts_with_local_model(DEFAULT_COMPOSE_FILE, "qwen3:4b"),
            "curie-worker",
            None,
        );
        assert!(cmd
            .env
            .contains(&(String::from("CURIE_MODEL"), String::from("qwen3:4b"))));
        assert!(cmd
            .env
            .contains(&(String::from("CURIE_FAKE_MODEL"), String::from("0"))));
    }

    #[test]
    fn rebuild_command_minimal_suppresses_otel_endpoint() {
        let mut o = opts(DEFAULT_COMPOSE_FILE);
        o.minimal = true;
        let cmd = rebuild_command(&o, "curie-worker", None);
        assert!(cmd
            .env
            .contains(&(String::from("OTEL_EXPORTER_OTLP_ENDPOINT"), String::new())));
        assert!(cmd.display().contains("--profile core"));
    }

    #[test]
    fn rebuild_command_respects_slack_profile() {
        let mut o = opts(DEFAULT_COMPOSE_FILE);
        o.slack = true;
        let display = rebuild_command(&o, "curie-dispatcher", None).display();
        assert!(display.contains("--profile slack"));
    }

    /// #749/ADR-0070 precedence: a credential exported in the SHELL always wins
    /// over the same name in the opt-in `.env`, so a shell-present name is never
    /// taken from the file. Here the shell already has `ANTHROPIC_API_KEY`, so the
    /// file copy is dropped; nothing is injected and the mode stays whatever the
    /// shell dictated (live, since the shell has the credential).
    #[test]
    fn env_file_up_plan_shell_env_wins_over_dotenv() {
        let parsed = vec![("ANTHROPIC_API_KEY".to_string(), "from-file".to_string())];
        let (creds, mode) = resolve_env_file_up_plan(
            &parsed,
            &|name| name == "ANTHROPIC_API_KEY", // shell already exports it
            None,
            true, // shell has the credential
        );
        assert!(
            creds.is_empty(),
            "a shell-present credential must not be taken from the file; got {creds:?}"
        );
        assert_eq!(mode, ModelMode::LiveFromCredential);
    }

    /// A credential present ONLY in the `.env` (absent from the shell) is
    /// injected and still flips the stack live, so a bundle boots on the real
    /// model with no `source` step.
    #[test]
    fn env_file_up_plan_dotenv_only_credential_boots_live() {
        let parsed = vec![("ANTHROPIC_API_KEY".to_string(), "sk-from-file".to_string())];
        let (creds, mode) = resolve_env_file_up_plan(
            &parsed,
            &|_| false, // shell exports nothing
            None,
            false,
        );
        assert_eq!(
            creds,
            vec![("ANTHROPIC_API_KEY".to_string(), "sk-from-file".to_string())]
        );
        assert_eq!(mode, ModelMode::LiveFromCredential);
    }

    /// The shell's `CURIE_FAKE_MODEL` pin still wins over a `.env` credential:
    /// the operator explicitly asked for the fake model, so a file credential
    /// does not silently override it (parity with a shell credential).
    #[test]
    fn env_file_up_plan_shell_fake_pin_beats_dotenv_credential() {
        let parsed = vec![("ANTHROPIC_API_KEY".to_string(), "sk-from-file".to_string())];
        let (creds, mode) = resolve_env_file_up_plan(&parsed, &|_| false, Some("1"), false);
        // The credential is still injected (present for the runner), but the mode
        // honors the pin.
        assert_eq!(creds.len(), 1);
        assert_eq!(mode, ModelMode::FakePinnedDespiteCredential);
    }

    /// The injected `.env` credential travels as masked `secret_env`: its raw
    /// value never appears in the argv or the printed command line, only a masked
    /// prefix. This is the leak-prevention property (cli/CLAUDE.md: credentials
    /// masked, never printed).
    #[test]
    fn env_file_credential_is_masked_never_printed() {
        let secret = "sk-ant-supersecretvalue";
        let mut o = opts(DEFAULT_COMPOSE_FILE);
        o.model_mode = ModelMode::LiveFromCredential;
        let cmd = up_command(&o)
            .with_secret_env(vec![("ANTHROPIC_API_KEY".to_string(), secret.to_string())]);
        let display = cmd.display();
        assert!(
            display.contains("ANTHROPIC_API_KEY=sk-ant-s***"),
            "the token must be masked in the printed command line; got {display}"
        );
        assert!(
            !display.contains(secret),
            "the raw token leaked into the printed command line: {display}"
        );
        assert!(
            !cmd.argv().iter().any(|a| a.contains(secret)),
            "the raw token leaked into argv: {:?}",
            cmd.argv()
        );
        // The credential rides secret_env, not the plain env vec.
        assert!(cmd.env.iter().all(|(k, _)| k != "ANTHROPIC_API_KEY"));
        assert!(cmd
            .secret_env
            .contains(&("ANTHROPIC_API_KEY".to_string(), secret.to_string())));
    }

    /// #853: given the SAME inputs a `local up --env-file` resolved -- a
    /// file-only credential folded into `LiveFromCredential`, plus that
    /// credential to inject as masked `secret_env` -- `local rebuild` builds the
    /// identical model/credential wiring, so the rebuilt service comes back LIVE
    /// rather than reverting to compose's fake default. Asserted on the resolved
    /// plan (the env and secret_env of the built command), not on flag presence.
    /// Both verbs share `apply_credential_plan`, so identical inputs cannot diverge.
    #[test]
    fn rebuild_matches_up_env_file_wiring() {
        let secret = "sk-ant-fromfile";
        let mut o = opts(DEFAULT_COMPOSE_FILE);
        // The mode a `.env`-only credential resolves to (see
        // env_file_up_plan_dotenv_only_credential_boots_live).
        o.model_mode = ModelMode::LiveFromCredential;
        let creds = vec![("ANTHROPIC_API_KEY".to_string(), secret.to_string())];

        let up = up_command(&o).with_secret_env(creds.clone());
        let rebuilt = rebuild_command(&o, "curie-worker", None).with_secret_env(creds.clone());

        // The live-model flip is present on both, and the plain env + masked
        // credential wiring match exactly across the two verbs.
        assert!(up
            .env
            .contains(&(String::from("CURIE_FAKE_MODEL"), String::from("0"))));
        assert_eq!(up.env, rebuilt.env, "rebuild env drifted from up env");
        assert_eq!(
            up.secret_env, rebuilt.secret_env,
            "rebuild secret_env drifted from up secret_env"
        );
        assert!(rebuilt
            .secret_env
            .contains(&("ANTHROPIC_API_KEY".to_string(), secret.to_string())));
    }

    /// #853: the `--env-file` credential a rebuild injects is masked in the
    /// printed command line and never lands in argv -- the same leak-prevention
    /// property `env_file_credential_is_masked_never_printed` proves for `up`
    /// must hold on the rebuild path too (cli/CLAUDE.md: credentials masked,
    /// never printed).
    #[test]
    fn rebuild_env_file_credential_is_masked_never_printed() {
        let secret = "sk-ant-supersecretvalue";
        let mut o = opts(DEFAULT_COMPOSE_FILE);
        o.model_mode = ModelMode::LiveFromCredential;
        let cmd = rebuild_command(&o, "curie-worker", None)
            .with_secret_env(vec![("ANTHROPIC_API_KEY".to_string(), secret.to_string())]);
        let display = cmd.display();
        assert!(
            display.contains("ANTHROPIC_API_KEY=sk-ant-s***"),
            "the token must be masked in the printed command line; got {display}"
        );
        assert!(
            !display.contains(secret),
            "the raw token leaked into the printed command line: {display}"
        );
        assert!(
            !cmd.argv().iter().any(|a| a.contains(secret)),
            "the raw token leaked into argv: {:?}",
            cmd.argv()
        );
        assert!(cmd.env.iter().all(|(k, _)| k != "ANTHROPIC_API_KEY"));
        assert!(cmd
            .secret_env
            .contains(&("ANTHROPIC_API_KEY".to_string(), secret.to_string())));
    }

    /// No `--env-file` means no file read and no injected credentials -- the
    /// mode is the shell-only decision.
    #[test]
    fn load_env_file_up_plan_none_reads_nothing() {
        let (creds, _mode) = load_env_file_up_plan(None).unwrap();
        assert!(creds.is_empty());
    }

    #[test]
    fn resolve_model_mode_truth_table() {
        // No credential -> DefaultFake regardless of any pin.
        assert_eq!(resolve_model_mode(None, false), ModelMode::DefaultFake);
        assert_eq!(resolve_model_mode(Some("1"), false), ModelMode::DefaultFake);
        assert_eq!(
            resolve_model_mode(Some("banana"), false),
            ModelMode::DefaultFake
        );
        // Credential + no explicit pin -> live.
        assert_eq!(
            resolve_model_mode(None, true),
            ModelMode::LiveFromCredential
        );
        // Credential + truthy pin (any casing the runner accepts) -> fake pinned.
        for pin in ["1", "true", "YES", "Yes"] {
            assert_eq!(
                resolve_model_mode(Some(pin), true),
                ModelMode::FakePinnedDespiteCredential,
                "pin {pin:?} should pin fake"
            );
        }
        // Credential + non-truthy pin -> live (0/off/garbage are not "fake on").
        // A whitespace-padded value like " true " is not truthy because the
        // runner does not trim before comparing.
        for pin in ["0", "banana", "off", "", " true "] {
            assert_eq!(
                resolve_model_mode(Some(pin), true),
                ModelMode::LiveFromCredential,
                "pin {pin:?} should stay live"
            );
        }
    }

    #[test]
    fn fake_model_env_override_maps_all_three_modes() {
        assert_eq!(
            fake_model_env_override(ModelMode::LiveFromCredential),
            Some(("CURIE_FAKE_MODEL".to_string(), "0".to_string()))
        );
        assert_eq!(
            fake_model_env_override(ModelMode::FakePinnedDespiteCredential),
            None
        );
        assert_eq!(fake_model_env_override(ModelMode::DefaultFake), None);
    }

    #[test]
    fn up_live_from_credential_injects_fake_zero() {
        let mut o = opts(DEFAULT_COMPOSE_FILE);
        o.model_mode = ModelMode::LiveFromCredential;
        let cmd = up_command(&o);
        assert!(
            cmd.env
                .contains(&(String::from("CURIE_FAKE_MODEL"), String::from("0"))),
            "live-from-credential must inject CURIE_FAKE_MODEL=0; env={:?}",
            cmd.env
        );
        assert!(
            cmd.display().contains("CURIE_FAKE_MODEL=0"),
            "display must show the injected env: {}",
            cmd.display()
        );
    }

    #[test]
    fn up_fake_pinned_does_not_inject() {
        let mut o = opts(DEFAULT_COMPOSE_FILE);
        o.model_mode = ModelMode::FakePinnedDespiteCredential;
        let cmd = up_command(&o);
        assert!(
            !cmd.env.iter().any(|(k, _)| k == "CURIE_FAKE_MODEL"),
            "fake-pinned must leave compose's default alone; env={:?}",
            cmd.env
        );
    }

    #[test]
    fn up_default_fake_does_not_inject() {
        let cmd = up_command(&opts(DEFAULT_COMPOSE_FILE));
        assert!(
            !cmd.env.iter().any(|(k, _)| k == "CURIE_FAKE_MODEL"),
            "default-fake must leave compose's default alone; env={:?}",
            cmd.env
        );
    }

    #[test]
    fn up_local_model_unchanged_by_model_mode() {
        // --local-model owns the live env; a LiveFromCredential model_mode must
        // not duplicate or override it (exactly one CURIE_FAKE_MODEL=0, plus the
        // ollama routing env).
        let mut o = opts_with_local_model(DEFAULT_COMPOSE_FILE, "qwen3:4b");
        o.model_mode = ModelMode::LiveFromCredential;
        let cmd = up_command(&o);
        assert_eq!(
            cmd.env
                .iter()
                .filter(|(k, _)| k == "CURIE_FAKE_MODEL")
                .count(),
            1,
            "exactly one CURIE_FAKE_MODEL under --local-model; env={:?}",
            cmd.env
        );
        assert!(cmd
            .env
            .contains(&(String::from("CURIE_MODEL"), String::from("qwen3:4b"))));
        assert!(cmd.env.contains(&(
            String::from("CURIE_MODEL_BASE_URL"),
            String::from("http://ollama:11434"),
        )));
    }

    #[test]
    fn up_slack_appends_slack_profile() {
        let mut opts = opts(DEFAULT_COMPOSE_FILE);
        opts.slack = true;
        let cmd = up_command(&opts);
        assert_eq!(
            cmd.display(),
            "COMPOSE_PROJECT_NAME=curie CURIE_DOCKER_NETWORK=curie_runner CURIE_WORKER_OTEL_EXPORTER_OTLP_ENDPOINT= LANGFUSE_HOST= OTEL_EXPORTER_OTLP_ENDPOINT= docker compose --profile core --profile ui --profile slack -p curie -f compose.dev.yaml up -d --wait"
        );
    }

    #[test]
    fn up_minimal_slack_uses_core_and_slack() {
        let mut opts = opts(DEFAULT_COMPOSE_FILE);
        opts.minimal = true;
        opts.slack = true;
        let display = up_command(&opts).display();
        assert!(display.contains("--profile core"), "{display}");
        assert!(display.contains("--profile slack"), "{display}");
        assert!(!display.contains("--profile full"), "{display}");
    }

    #[test]
    fn up_local_model_and_slack_keep_profile_order() {
        let mut opts = opts_with_local_model(DEFAULT_COMPOSE_FILE, "qwen3:4b");
        opts.slack = true;
        let display = up_command(&opts).display();
        assert!(
            display.contains("--profile core --profile ui --profile local-model --profile slack"),
            "{display}"
        );
    }

    #[test]
    fn up_minimal_uses_core_profile() {
        let mut o = opts(DEFAULT_COMPOSE_FILE);
        o.minimal = true;
        let cmd = up_command(&o);
        // The empty endpoint is `--minimal`'s collector suppression (the `core`
        // profile starts no collector); `display` renders env before the program.
        assert_eq!(
            cmd.display(),
            "COMPOSE_PROJECT_NAME=curie CURIE_DOCKER_NETWORK=curie_runner CURIE_WORKER_OTEL_EXPORTER_OTLP_ENDPOINT= LANGFUSE_HOST= OTEL_EXPORTER_OTLP_ENDPOINT= docker compose --profile core -p curie -f compose.dev.yaml up -d --wait"
        );
    }

    #[test]
    fn minimal_and_local_model_combine() {
        let mut o = opts_with_local_model(DEFAULT_COMPOSE_FILE, "qwen3:4b");
        o.minimal = true;
        let cmd = up_command(&o);
        let display = cmd.display();
        assert!(display.contains("--profile core"), "{display}");
        assert!(display.contains("--profile local-model"), "{display}");
        assert!(!display.contains("--profile full"), "{display}");
        assert!(cmd
            .env
            .contains(&(String::from("CURIE_MODEL"), String::from("qwen3:4b"))));
        assert!(cmd
            .env
            .contains(&(String::from("COMPOSE_PROJECT_NAME"), String::from("curie"),)));
    }

    #[test]
    fn status_runs_ps() {
        let cmd = status_command(&opts(DEFAULT_COMPOSE_FILE));
        assert_eq!(
            cmd.display(),
            "docker compose -p curie -f compose.dev.yaml ps"
        );
    }

    #[test]
    fn deploy_unreachable_hint_reports_a_starting_local_stack_without_restarting_it() {
        let hint = deploy_unreachable_hint(
            "http://localhost:28000",
            Some(
                "NAME              IMAGE             SERVICE     STATUS\n\
                 curie-api-1       curie-api:dev     curie-api   Up 8 seconds (health: starting)",
            ),
        );

        assert!(
            hint.contains("local stack is still starting"),
            "starting compose state must be named in the deploy recovery: {hint}"
        );
        assert!(
            hint.contains("curie local status"),
            "the deploy recovery must direct the operator to inspect the stack: {hint}"
        );
        assert!(
            !hint.contains("curie local up"),
            "a stack already starting must not be told to start again: {hint}"
        );
    }

    #[test]
    fn deploy_unreachable_hint_reports_an_absent_local_stack_and_status_recovery() {
        for compose_ps in [
            None,
            Some(""),
            Some("NAME   IMAGE   COMMAND   SERVICE   CREATED   STATUS   PORTS"),
        ] {
            let hint = deploy_unreachable_hint("http://localhost:28000", compose_ps);

            assert!(
                hint.contains("no local services are running"),
                "an empty compose state must be named in the deploy recovery: {hint}"
            );
            assert!(
                hint.contains("curie local up"),
                "an absent stack must be told how to start: {hint}"
            );
            assert!(
                hint.contains("curie local status"),
                "the recovery must include state inspection: {hint}"
            );
        }
    }

    #[test]
    fn deploy_unreachable_hint_treats_restarting_as_services_present() {
        let hint = deploy_unreachable_hint(
            crate::message::DEFAULT_LOCAL_API_URL,
            Some(
                "NAME          IMAGE           SERVICE     STATUS\n\
                 curie-api-1   curie-api:dev   curie-api   Restarting (1) 2 seconds ago",
            ),
        );

        assert!(
            hint.contains("local services are present"),
            "a restarting service is present, not starting: {hint}"
        );
        assert!(
            !hint.contains("local stack is still starting"),
            "restarting must not be reported as initial startup: {hint}"
        );
        assert!(
            !hint.contains("curie local up"),
            "a present service must not be told to start again: {hint}"
        );
    }

    #[test]
    fn deploy_unreachable_hint_reports_nonstarting_services_as_present() {
        let hint = deploy_unreachable_hint(
            crate::message::DEFAULT_LOCAL_API_URL,
            Some(
                "NAME          IMAGE           SERVICE     STATUS\n\
                 curie-api-1   curie-api:dev   curie-api   Up 30 seconds (healthy)",
            ),
        );

        assert!(
            hint.contains("local services are present"),
            "a running service must be reported as present: {hint}"
        );
        assert!(
            hint.contains("curie local status"),
            "present service guidance must retain status inspection: {hint}"
        );
        assert!(
            !hint.contains("curie local up"),
            "a running service must not be told to start again: {hint}"
        );
    }

    /// Stub `docker` for the #1925 tag derivation: a running api container on
    /// `:dev`, a dispatcher image that exists at that tag, and nothing else.
    /// Everything the derivation asks about is answered here, so the test drives
    /// the real `resolve_stack_image_env` with no daemon.
    fn install_stack_tag_docker(
        tools: &std::path::Path,
        log: &std::path::Path,
    ) -> DeployDiagnosisEnvRestore {
        let docker = tools.join("docker");
        std::fs::write(
            &docker,
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$CURIE_TEST_DOCKER_LOG\"\n\
             case \"$*\" in\n\
               'ps -a --filter label=com.docker.compose.service=curie-api --filter label=com.docker.compose.project=curie --format {{.Names}}')\n\
                 echo curie-curie-api-1; exit 0;;\n\
               'inspect --format {{ .Config.Image }} curie-curie-api-1')\n\
                 echo ghcr.io/curie-eng/curie-api:dev; exit 0;;\n\
               'image inspect --format {{ .Id }} ghcr.io/curie-eng/curie-dispatcher:dev')\n\
                 echo sha256:1; exit 0;;\n\
             esac\n\
             exit 1\n",
        )
        .expect("write fake docker executable");
        use std::os::unix::fs::PermissionsExt;
        let mut permissions = std::fs::metadata(&docker)
            .expect("read fake docker metadata")
            .permissions();
        permissions.set_mode(0o755);
        std::fs::set_permissions(&docker, permissions)
            .expect("make fake docker executable runnable");
        install_recording_docker_env(tools, log)
    }

    /// `resolve_stack_image_env` end to end against the stub: the base tag comes
    /// off the running api container, the dispatcher rides its own variable
    /// because that image exists, and the runner/ui variables stay unset because
    /// they do not -- which is what keeps CI's `ci-local` base tag from asking
    /// for images nothing built.
    #[tokio::test]
    async fn resolve_stack_image_env_reads_the_running_stack() {
        let _lock = crate::PROCESS_ENV_LOCK.lock().await;
        let tools = tempfile::tempdir().expect("create fake docker directory");
        let log = tools.path().join("docker.log");
        let _restore = install_stack_tag_docker(tools.path(), &log);

        let mut o = opts(DEFAULT_COMPOSE_FILE);
        resolve_stack_image_env(&mut o).await;

        assert!(
            o.stack_image_env
                .contains(&("CURIE_BASE_TAG".into(), "dev".into())),
            "{:?}",
            o.stack_image_env
        );
        assert!(
            o.stack_image_env.contains(&(
                "CURIE_DISPATCHER_IMAGE".into(),
                "ghcr.io/curie-eng/curie-dispatcher:dev".into()
            )),
            "{:?}",
            o.stack_image_env
        );
        assert!(
            !o.stack_image_env
                .iter()
                .any(|(k, _)| k == "CURIE_RUNNER_IMAGE"),
            "an absent image was pinned: {:?}",
            o.stack_image_env
        );

        // And it lands on the compose child, which is the whole point.
        assert!(
            up_command(&o)
                .env
                .contains(&("CURIE_BASE_TAG".into(), "dev".into())),
            "{:?}",
            up_command(&o).env
        );
    }

    /// The one-shot image resolver is one best-effort chain: identify the API
    /// container, read its image tag, then check the requested sibling image at
    /// that exact tag. Pin the API label and every argv in the chain so a caller
    /// cannot silently derive the tag from the worker's untagged overlay.
    #[tokio::test]
    async fn running_stack_image_uses_the_api_tag_and_checks_the_candidate() {
        let mut expected = std::collections::VecDeque::from([
            (
                "docker ps -a --filter label=com.docker.compose.service=curie-api --filter label=com.docker.compose.project=curie --format '{{.Names}}'",
                Ok::<_, anyhow::Error>((true, "curie-curie-api-1\n".into(), String::new())),
            ),
            (
                "docker inspect --format '{{ .Config.Image }}' curie-curie-api-1",
                Ok((
                    true,
                    "ghcr.io/curie-eng/curie-api:dev\n".into(),
                    String::new(),
                )),
            ),
            (
                "docker image inspect --format '{{ .Id }}' ghcr.io/curie-eng/curie-dispatcher:dev",
                Ok((true, "sha256:1\n".into(), String::new())),
            ),
        ]);
        let mut issued = Vec::new();
        let mut capture = |command: OpsCommand| {
            let display = command.display();
            issued.push(display.clone());
            let (wanted, reply) = expected
                .pop_front()
                .expect("resolver issued more than the three expected docker probes");
            std::future::ready(if display == wanted {
                reply
            } else {
                Err(anyhow::anyhow!("expected `{wanted}`, received `{display}`"))
            })
        };

        let image =
            running_stack_image_with("curie-dispatcher", &mut capture, COMPOSE_PROJECT).await;

        assert_eq!(
            image.as_deref(),
            Some("ghcr.io/curie-eng/curie-dispatcher:dev")
        );
        assert!(expected.is_empty(), "resolver skipped a docker probe");
        assert_eq!(
            issued,
            [
                "docker ps -a --filter label=com.docker.compose.service=curie-api --filter label=com.docker.compose.project=curie --format '{{.Names}}'",
                "docker inspect --format '{{ .Config.Image }}' curie-curie-api-1",
                "docker image inspect --format '{{ .Id }}' ghcr.io/curie-eng/curie-dispatcher:dev",
            ]
        );

        macro_rules! resolve_with {
            ($replies:expr) => {{
                let mut replies: std::collections::VecDeque<
                    anyhow::Result<(bool, String, String)>,
                > = $replies.into();
                let mut capture = |_command: OpsCommand| {
                    std::future::ready(
                        replies
                            .pop_front()
                            .expect("resolver issued an unexpected docker probe"),
                    )
                };
                let result =
                    running_stack_image_with("curie-dispatcher", &mut capture, COMPOSE_PROJECT)
                        .await;
                assert!(
                    replies.is_empty(),
                    "resolver skipped an expected docker probe"
                );
                result
            }};
        }

        assert_eq!(
            resolve_with!([Ok((false, String::new(), "daemon unavailable".into()))]),
            None,
            "a nonzero docker probe must leave compose's default in force"
        );
        assert_eq!(
            resolve_with!([Err(anyhow::anyhow!("docker is unreadable"))]),
            None,
            "an unreadable docker probe must leave compose's default in force"
        );
        assert_eq!(
            resolve_with!([
                Ok((true, "curie-curie-api-1\n".into(), String::new())),
                Ok((true, "curie-api\n".into(), String::new())),
            ]),
            None,
            "an untagged API image cannot identify a sibling image"
        );
        assert_eq!(
            resolve_with!([
                Ok((true, "curie-curie-api-1\n".into(), String::new())),
                Ok((
                    true,
                    "ghcr.io/curie-eng/curie-api@sha256:abc\n".into(),
                    String::new(),
                )),
            ]),
            None,
            "a digest-pinned API image has no reusable tag"
        );
        assert_eq!(
            resolve_with!([
                Ok((true, "curie-curie-api-1\n".into(), String::new())),
                Ok((
                    true,
                    "ghcr.io/curie-eng/curie-api:dev\n".into(),
                    String::new(),
                )),
                Ok((false, String::new(), "No such image".into())),
            ]),
            None,
            "a missing dispatcher candidate must leave compose's default in force"
        );
    }

    /// A `--build` stack that was STOPPED rather than torn down still records
    /// its tag, and `up` is how an operator restarts it -- so that restart must
    /// not be the moment the stack quietly reverts to `:latest`. The stub answers
    /// only the `-a` form, so a derivation that looked at running containers
    /// alone finds nothing here and fails this test.
    #[tokio::test]
    async fn a_stopped_build_stack_still_yields_its_tag() {
        let _lock = crate::PROCESS_ENV_LOCK.lock().await;
        let tools = tempfile::tempdir().expect("create fake docker directory");
        let log = tools.path().join("docker.log");
        let _restore = install_stack_tag_docker(tools.path(), &log);

        let mut o = opts(DEFAULT_COMPOSE_FILE);
        resolve_stack_image_env(&mut o).await;

        assert!(
            o.stack_image_env
                .contains(&("CURIE_BASE_TAG".into(), "dev".into())),
            "a stopped --build stack lost its tag, so `up` would restart it on \
             `:latest`: {:?}",
            o.stack_image_env
        );
    }

    /// `--build` never pays for the probe: it has already decided the tag, and
    /// asking the stack would only offer it the one it is replacing.
    #[tokio::test]
    async fn resolve_stack_image_env_is_a_no_op_under_build() {
        let _lock = crate::PROCESS_ENV_LOCK.lock().await;
        let tools = tempfile::tempdir().expect("create fake docker directory");
        let log = tools.path().join("docker.log");
        let _restore = install_stack_tag_docker(tools.path(), &log);

        let mut o = opts(DEFAULT_COMPOSE_FILE);
        o.build = Some(BuildReach::Substitutes);
        resolve_stack_image_env(&mut o).await;

        assert!(o.stack_image_env.is_empty(), "{:?}", o.stack_image_env);
        assert!(
            !log.exists(),
            "a --build run probed docker: {}",
            std::fs::read_to_string(&log).unwrap_or_default()
        );
    }

    #[tokio::test]
    async fn custom_api_deploy_failure_does_not_read_local_compose_state() {
        let _lock = crate::PROCESS_ENV_LOCK.lock().await;
        let tools = tempfile::tempdir().expect("create fake docker directory");
        let log = tools.path().join("docker.log");
        let _restore = install_recording_docker(tools.path(), &log);
        let transient = reqwest::Client::new()
            .get("http://127.0.0.1:1")
            .send()
            .await
            .expect_err("port 1 must refuse the test connection");

        let result: anyhow::Result<()> = Err(transient.into());
        let error = with_deploy_unreachable_hint(result, "https://api.example.com")
            .await
            .expect_err("the original deploy failure must remain an error");
        let rendered = format!("{error:#}");

        assert!(
            rendered.contains("Check that --api-url points to a reachable API"),
            "custom API guidance was replaced: {rendered}"
        );
        assert!(
            !log.exists(),
            "custom API failure must not invoke docker; calls: {}",
            std::fs::read_to_string(&log).unwrap_or_default()
        );
    }

    #[tokio::test]
    async fn default_api_deploy_failure_reads_the_running_curie_project() {
        let _lock = crate::PROCESS_ENV_LOCK.lock().await;
        let tools = tempfile::tempdir().expect("create fake docker directory");
        let log = tools.path().join("docker.log");
        let _restore = install_recording_docker(tools.path(), &log);
        std::env::set_var(
            "CURIE_TEST_DOCKER_OUTPUT",
            "curie-api-1   curie-api:dev   curie-api   Up 8 seconds (health: starting)",
        );
        let transient = reqwest::Client::new()
            .get("http://127.0.0.1:1")
            .send()
            .await
            .expect_err("port 1 must refuse the test connection");

        let result: anyhow::Result<()> = Err(crate::exit::operator_context(
            transient.into(),
            "the API request failed",
            None,
        ));
        let error = with_deploy_unreachable_hint(result, crate::message::DEFAULT_LOCAL_API_URL)
            .await
            .expect_err("the original deploy failure must remain an error");
        let (normal_message, _) = crate::exit::present_error(&error);
        let rendered = format!("{error:#}");
        let invocations = std::fs::read_to_string(&log).expect("read docker invocation log");

        assert_eq!(
            invocations.trim(),
            "compose -p curie ps",
            "diagnosis must inspect the running Curie project by name"
        );
        assert!(
            normal_message.contains("local stack is still starting"),
            "normal output must select the state aware compose diagnosis: {normal_message}"
        );
        assert!(
            !normal_message.contains("the API request failed"),
            "normal output must not select the inner generic context: {normal_message}"
        );
        assert!(
            rendered.contains("local stack is still starting"),
            "starting state was not reported: {rendered}"
        );
        assert!(
            rendered.contains("curie local status"),
            "state inspection guidance was omitted: {rendered}"
        );
        assert!(
            !rendered.contains("curie local up"),
            "a starting stack must not be told to start again: {rendered}"
        );
    }

    #[tokio::test]
    async fn default_api_deploy_failure_keeps_status_guidance_when_compose_is_unreadable() {
        let _lock = crate::PROCESS_ENV_LOCK.lock().await;
        let tools = tempfile::tempdir().expect("create fake docker directory");
        let log = tools.path().join("docker.log");
        let _restore = install_recording_docker(tools.path(), &log);
        std::env::set_var("CURIE_TEST_DOCKER_FAIL", "1");
        let transient = reqwest::Client::new()
            .get("http://127.0.0.1:1")
            .send()
            .await
            .expect_err("port 1 must refuse the test connection");

        let result: anyhow::Result<()> = Err(transient.into());
        let error = with_deploy_unreachable_hint(result, crate::message::DEFAULT_LOCAL_API_URL)
            .await
            .expect_err("the original deploy failure must remain an error");
        let rendered = format!("{error:#}");

        assert!(
            rendered.contains("could not read local compose state"),
            "compose failure must remain explicit: {rendered}"
        );
        assert!(
            rendered.contains("curie local status"),
            "unreadable compose state must retain status guidance: {rendered}"
        );
        assert!(
            !rendered.contains("curie local up"),
            "unreadable state must not claim services are absent: {rendered}"
        );
    }

    #[test]
    fn down_keeps_volumes_by_default() {
        let cmd = down_command(&LocalDownOpts {
            common: opts(DEFAULT_COMPOSE_FILE),
            wipe: false,
            yes: false,
        });
        assert_eq!(
            cmd.display(),
            "docker compose --profile core --profile ui --profile observability --profile full --profile local-model --profile slack -p curie -f compose.dev.yaml down"
        );
    }

    #[test]
    fn down_wipe_adds_volume_flag() {
        let cmd = down_command(&LocalDownOpts {
            common: opts(DEFAULT_COMPOSE_FILE),
            wipe: true,
            yes: false,
        });
        assert_eq!(
            cmd.display(),
            "docker compose --profile core --profile ui --profile observability --profile full --profile local-model --profile slack -p curie -f compose.dev.yaml down -v"
        );
    }

    /// `down` must tear down every profile `up` can start, regardless of which
    /// flags this particular invocation carries. Concretely: a plain `local
    /// down` (no `--slack`) must still pass `--profile slack` so a
    /// forgot-to-disconnect dispatcher (`restart: unless-stopped`) is reaped
    /// instead of orphaned holding a live Socket Mode connection (issue #233).
    #[test]
    fn down_passes_every_up_profile() {
        // A default `local down` -- no --slack, no --minimal, no --local-model.
        let display = down_command(&LocalDownOpts {
            common: opts(DEFAULT_COMPOSE_FILE),
            wipe: false,
            yes: false,
        })
        .display();
        for profile in [
            "core",
            "ui",
            "observability",
            "full",
            "local-model",
            "slack",
        ] {
            assert!(
                display.contains(&format!("--profile {profile}")),
                "down must pass --profile {profile}; got: {display}"
            );
        }
        // Every profile `up` can activate must be covered by `down`.
        for profile in up_activatable_profiles() {
            assert!(
                display.contains(&format!("--profile {profile}")),
                "down omits --profile {profile} that up can start; got: {display}"
            );
        }
    }

    #[test]
    fn custom_file_flows_through_every_verb() {
        let f = "compose.other.yaml";
        assert!(up_command(&opts(f))
            .display()
            .contains("-f compose.other.yaml"));
        assert!(status_command(&opts(f))
            .display()
            .contains("-f compose.other.yaml"));
        let down = down_command(&LocalDownOpts {
            common: opts(f),
            wipe: true,
            yes: true,
        });
        assert_eq!(
            down.display(),
            "docker compose --profile core --profile ui --profile observability --profile full --profile local-model --profile slack -p curie -f compose.other.yaml down -v"
        );
    }

    /// The endpoint constants are hardcoded; this asserts they still match the
    /// port mappings in the committed compose file (the "verify against the
    /// file" the task asks for, kept mechanical).
    fn placeholder_stack() -> crate::local_stack_keys::LocalStackCredentials {
        crate::local_stack_keys::LocalStackCredentials {
            api_key: "PLACEHOLDERapikey".into(),
            postgres_password: "PLACEHOLDERpgpass".into(),
        }
    }

    /// The masked plan names both install credentials and never the values.
    fn assert_carries_stack_secrets(cmd: &OpsCommand) {
        let line = cmd.display();
        for expected in [
            "CURIE_LOCAL_API_KEY=PLACEHOL***",
            "CURIE_LOCAL_POSTGRES_PASSWORD=PLACEHOL***",
        ] {
            assert!(line.contains(expected), "missing {expected}: {line}");
        }
        assert!(!line.contains("apikey"), "api key leaked: {line}");
        assert!(!line.contains("pgpass"), "postgres password leaked: {line}");
    }

    // #3557 + #853: `up` and `rebuild` attach the install credentials through
    // the one shared assembler, alongside (not instead of) the model credentials.
    #[test]
    fn up_and_rebuild_carry_the_install_credentials_masked() {
        let o = opts("compose.dev.yaml");
        let model = vec![(
            "ANTHROPIC_API_KEY".to_string(),
            "sk-PLACEHOLDER-model".to_string(),
        )];
        let up = with_stack_secret_env(
            up_command(&o),
            model.clone(),
            crate::local_stack_keys::compose_secret_env(&placeholder_stack()),
        );
        let rebuild = with_stack_secret_env(
            rebuild_command(&o, "curie-api", None),
            model,
            crate::local_stack_keys::compose_secret_env(&placeholder_stack()),
        );
        for cmd in [&up, &rebuild] {
            assert_carries_stack_secrets(cmd);
            let names: Vec<&str> = cmd.secret_env.iter().map(|(k, _)| k.as_str()).collect();
            assert_eq!(
                names,
                [
                    "ANTHROPIC_API_KEY",
                    "CURIE_LOCAL_API_KEY",
                    "CURIE_LOCAL_POSTGRES_PASSWORD"
                ],
                "model credentials must survive next to the install credentials"
            );
            assert!(
                !cmd.argv().iter().any(|a| a.contains("PLACEHOLDER")),
                "install credentials must never ride argv"
            );
        }
    }

    // #3557: a rebuild of a stack that predates the store passes no install
    // credential, so compose's fallbacks keep matching what that stack runs.
    #[test]
    fn rebuild_with_no_store_passes_no_stack_secret_env() {
        let dir = tempfile::tempdir().unwrap();
        let o = opts("compose.dev.yaml");
        let stack_env =
            crate::local_stack_keys::running_stack_secret_env_in(dir.path(), "curie").unwrap();
        let rebuild = with_stack_secret_env(
            rebuild_command(&o, "curie-api", None),
            vec![("ANTHROPIC_API_KEY".into(), "sk-PLACEHOLDER-model".into())],
            stack_env,
        );
        let names: Vec<&str> = rebuild.secret_env.iter().map(|(k, _)| k.as_str()).collect();
        assert_eq!(names, ["ANTHROPIC_API_KEY"]);
        assert!(
            !dir.path().join("local").exists(),
            "rebuild must not write the store"
        );
    }

    #[test]
    fn stack_key_note_names_the_path_not_the_key() {
        let note = stack_key_note(Path::new("/cfg/local/curie.json"));
        assert!(note.contains("/cfg/local/curie.json"), "{note}");
        // #1047: the console signs in with a CLI-minted login code, never the key.
        assert!(note.contains("curie local console login"), "{note}");
        assert!(!note.contains("api_key="), "{note}");
    }

    #[test]
    fn endpoints_match_compose_file() {
        let compose = read_compose("compose.dev.yaml");
        // Each printed host port must appear as a loopback-only
        // `"127.0.0.1:<host>:<container>"` mapping (#3557).
        for (label, host_port) in [
            ("Curie API", "28000"),
            ("Curie Console", "28080"),
            ("Langfuse UI", "23000"),
            ("Postgres", "25432"),
            ("Valkey", "26379"),
            ("ClickHouse HTTP", "28123"),
            ("RustFS S3", "29000"),
            ("RustFS console", "29001"),
            ("OTel gRPC", "24317"),
            ("OTel HTTP", "24318"),
        ] {
            assert!(
                compose.contains(&format!("\"127.0.0.1:{host_port}:")),
                "compose.dev.yaml no longer maps host port {host_port} on loopback for {label}"
            );
            assert!(
                ENDPOINTS.iter().any(|(_, url, _)| url.contains(host_port)),
                "ENDPOINTS missing {host_port} for {label}"
            );
        }
        // The console must be advertised in wired mode (?api=1); the published UI
        // image is fixture-by-default and only talks to the API when the URL
        // carries this param.
        let console = ENDPOINTS
            .iter()
            .find(|(label, _, _)| *label == "Curie Console")
            .expect("Curie Console endpoint present");
        assert!(
            console.1.contains("api=1"),
            "Curie Console endpoint must be the wired ?api=1 URL, got {}",
            console.1
        );
    }

    // ADR 0093's preflight reads compose's model cache and inspects compose's
    // ollama image, but names both from Rust -- two sibling definitions of the
    // same fact, the drift shape this repo keeps getting bitten by. If the
    // compose file renames the volume or bumps the image tag without this
    // constant following, the preflight probes an empty volume and refuses a
    // machine that has the model, or inspects an image compose never runs and
    // waves through a machine that does not. Same guard shape as
    // `endpoints_match_compose_file` directly above.
    #[test]
    fn compose_ollama_volume_and_image_match_the_compose_file() {
        let compose = read_compose("compose.dev.yaml");
        // `up_command` pins COMPOSE_PROJECT_NAME=curie, so compose's declared
        // `ollama_data` volume is created as `curie_ollama_data`.
        assert!(
            compose.contains("\n  ollama_data:"),
            "compose.dev.yaml no longer declares the `ollama_data` volume that {COMPOSE_OLLAMA_VOLUME} names"
        );
        assert!(
            compose.contains("- ollama_data:/root/.ollama"),
            "compose.dev.yaml no longer mounts ollama_data at /root/.ollama, which is the path the preflight probes"
        );
        assert_eq!(
            COMPOSE_OLLAMA_VOLUME, "curie_ollama_data",
            "the volume name is <COMPOSE_PROJECT_NAME>_<declared volume>, and up_command pins the project to `curie`"
        );
        let project_pinned = up_command(&opts_with_local_model(DEFAULT_COMPOSE_FILE, "qwen3:4b"))
            .env
            .contains(&(String::from("COMPOSE_PROJECT_NAME"), String::from("curie")));
        assert!(
            project_pinned,
            "COMPOSE_OLLAMA_VOLUME's `curie_` prefix depends on up_command pinning the project name"
        );
        // The image the preflight inspects must be the image compose runs.
        assert!(
            compose.contains(&format!("image: {}", crate::commands::DEFAULT_OLLAMA_IMAGE)),
            "compose.dev.yaml no longer runs {}, so the preflight would inspect an image the stack never uses",
            crate::commands::DEFAULT_OLLAMA_IMAGE
        );
    }

    /// The services that must carry `profiles: *core_profiles`.
    const CORE_SERVICES: &[&str] = &[
        "postgres",
        "valkey",
        "curie-migrate",
        "curie-api",
        "curie-worker",
        "curie-gateway-replay-perms",
        "curie-channel-gateway",
    ];

    /// The 1 service that must carry `profiles: *ui_profiles`.
    const UI_SERVICES: &[&str] = &["curie-ui"];

    /// The 3 services that must carry `profiles: *storage_profiles`.
    const STORAGE_SERVICES: &[&str] = &["rustfs-perms", "rustfs", "rustfs-init"];

    /// The 5 services that must carry `profiles: *observability_profiles`.
    const OBSERVABILITY_SERVICES: &[&str] = &[
        "clickhouse",
        "langfuse-worker",
        "langfuse-web",
        "otel-collector-perms",
        "otel-collector",
    ];

    /// Return the YAML block for `service`: everything from its `  <service>:`
    /// header up to the next top-level (2-space-indented) service header. Used
    /// to assert a profile anchor lives inside the *right* service block, so a
    /// per-service profile swap fails the test rather than passing on counts.
    fn service_block<'a>(compose: &'a str, service: &str) -> &'a str {
        let header = format!("\n  {service}:\n");
        let start = compose
            .find(&header)
            .unwrap_or_else(|| panic!("service {service} not found"));
        let after = start + header.len();
        let rest = &compose[after..];
        // The next service header is the next "\n  " whose following char is not
        // a space (deeper-indented keys start with "\n    ").
        let end = rest
            .match_indices("\n  ")
            .find(|(i, _)| rest[i + 3..].starts_with(|c: char| c != ' '))
            .map(|(i, _)| i)
            .unwrap_or(rest.len());
        &rest[..end]
    }

    /// Assert the shared core/full profile binding in a compose file:
    /// the anchors are declared, the counts hold, AND each service block carries
    /// the anchor it should (so swapping a service's profile fails the test).
    fn assert_core_full_bindings(compose: &str, file: &str) {
        assert!(
            compose.contains("x-core-profiles: &core_profiles [core, full]"),
            "{file} missing core anchor"
        );
        assert!(
            compose.contains("x-ui-profiles: &ui_profiles [ui, full]"),
            "{file} missing ui anchor"
        );
        assert!(
            compose.contains(
                "x-observability-profiles: &observability_profiles [observability, full]"
            ),
            "{file} missing observability anchor"
        );
        assert_eq!(
            compose.matches("profiles: *core_profiles").count(),
            CORE_SERVICES.len(),
            "{file} core-profile count"
        );
        assert_eq!(
            compose.matches("profiles: *ui_profiles").count(),
            UI_SERVICES.len(),
            "{file} ui-profile count"
        );
        assert_eq!(
            compose.matches("profiles: *observability_profiles").count(),
            OBSERVABILITY_SERVICES.len(),
            "{file} observability-profile count"
        );
        for service in CORE_SERVICES {
            let block = service_block(compose, service);
            assert!(
                block.contains("profiles: *core_profiles"),
                "{file}: {service} block must bind *core_profiles"
            );
            assert!(
                !block.contains("profiles: *observability_profiles"),
                "{file}: {service} block must not bind *observability_profiles"
            );
        }
        for service in UI_SERVICES {
            let block = service_block(compose, service);
            assert!(
                block.contains("profiles: *ui_profiles"),
                "{file}: {service} block must bind *ui_profiles"
            );
            assert!(
                !block.contains("profiles: *observability_profiles"),
                "{file}: {service} block must not bind *observability_profiles"
            );
        }
        for service in STORAGE_SERVICES {
            assert!(
                service_block(compose, service).contains("profiles: *storage_profiles"),
                "{file}: {service} block must bind *storage_profiles"
            );
        }
        for service in OBSERVABILITY_SERVICES {
            let block = service_block(compose, service);
            assert!(
                block.contains("profiles: *observability_profiles"),
                "{file}: {service} block must bind *observability_profiles"
            );
            assert!(
                !block.contains("profiles: *core_profiles"),
                "{file}: {service} block must not bind *core_profiles"
            );
        }
    }

    /// Lock which endpoints are advertised under `--minimal`, default (`core` +
    /// `ui`), and `--observability`.
    #[test]
    fn minimal_advertises_only_core_endpoints() {
        let resources = LocalResources::shared_default(DEFAULT_COMPOSE_FILE);
        let minimal: Vec<String> = advertised_endpoints(&resources, true, false, false)
            .into_iter()
            .map(|(label, _)| label)
            .collect();
        assert_eq!(minimal, vec!["Curie API", "Postgres", "Valkey"]);
        let default_ep: Vec<String> = advertised_endpoints(&resources, false, false, false)
            .into_iter()
            .map(|(label, _)| label)
            .collect();
        assert_eq!(
            default_ep,
            vec!["Curie API", "Curie Console", "Postgres", "Valkey"]
        );
        let obs_ep: Vec<String> = advertised_endpoints(&resources, false, true, false)
            .into_iter()
            .map(|(label, _)| label)
            .collect();
        assert!(obs_ep.iter().any(|l| l == "Langfuse UI"));
        assert!(obs_ep.iter().any(|l| l == "ClickHouse HTTP"));
        assert!(obs_ep.iter().any(|l| l == "RustFS S3"));
        assert!(obs_ep.iter().any(|l| l == "RustFS console"));
        assert!(obs_ep.iter().any(|l| l == "Curie Console"));
        let minimal_obs_ep: Vec<String> = advertised_endpoints(&resources, true, true, false)
            .into_iter()
            .map(|(label, _)| label)
            .collect();
        assert!(minimal_obs_ep.iter().any(|l| l == "Langfuse UI"));
        assert!(!minimal_obs_ep.iter().any(|l| l == "Curie Console"));
    }

    #[test]
    fn compose_file_declares_core_and_full_profiles() {
        let compose = read_compose("compose.dev.yaml");
        assert_core_full_bindings(&compose, "compose.dev.yaml");
    }

    #[test]
    fn compose_file_makes_gateway_slack_stub_overridable() {
        let compose = read_compose("compose.dev.yaml");
        assert!(compose.contains(
            "      SLACK_API_BASE_URL: ${SLACK_API_BASE_URL-http://localhost:8155/api/}"
        ));
        assert!(compose.contains("      SLACK_BOT_TOKEN: ${SLACK_BOT_TOKEN:-xoxb-dev}"));
    }

    /// The dev trio of trusted Slack origins (ADR-0096 D4.4) must stay on the
    /// compose worker, overridable by the operator. `local message` binds its
    /// reply stub on `localhost`/`127.0.0.1` (native Linux) or
    /// `host.docker.internal` (Docker Desktop), and the single
    /// `SLACK_API_BASE_URL` above cannot name all three, so without these the
    /// worker's origin pin refuses the local reply loop and the turn never
    /// finalizes. `compose/generate_release_compose.py` derives
    /// compose.release.yaml from this file by text transform, so the release
    /// asset (and the `local-release` ladder rung) inherits whatever this line
    /// says -- the two move together by construction, and this test is what
    /// keeps the dev half from being dropped. DEV ONLY: the chart's
    /// `worker.slackTrustedOrigins` default stays empty.
    #[test]
    fn compose_file_trusts_the_local_stub_origins() {
        let compose = read_compose("compose.dev.yaml");
        assert!(
            compose.contains(
                "      - CURIE_SLACK_TRUSTED_ORIGINS=${CURIE_SLACK_TRUSTED_ORIGINS-\
                 http://localhost,http://127.0.0.1,http://host.docker.internal}"
            ),
            "compose.dev.yaml must trust the local stub origins so the release \
             compose derived from it does too"
        );
    }

    #[test]
    fn compose_file_declares_slack_dispatcher_profile() {
        let compose = read_compose("compose.dev.yaml");
        let dispatcher = compose
            .split("  curie-dispatcher:")
            .nth(1)
            .expect("curie-dispatcher service present");
        assert!(dispatcher.contains("    profiles: [slack]"));
        assert!(!dispatcher.contains("profiles: *core_profiles"));
        assert!(!dispatcher.contains("profiles: *full_profiles"));
        assert!(dispatcher.contains("      VALKEY_HOST: valkey"));
        assert!(dispatcher.contains("      SLACK_APP_TOKEN: ${SLACK_APP_TOKEN:-}"));
    }

    /// Regression: rebuilding the BASE images is not enough. `curie-worker` is a
    /// compose-built overlay over the published base, and without `--build` on
    /// the compose child, compose reuses the overlay it baked over the PREVIOUS
    /// base -- so a stack reported as source-built ran yesterday's worker on
    /// today's base, and a real turn recorded no `post_state` because the code
    /// that extracts it was in the layer that never got rebuilt.
    #[test]
    fn build_rebuilds_the_compose_overlays_too() {
        let mut o = opts(DEFAULT_COMPOSE_FILE);
        o.build = Some(BuildReach::Substitutes);

        let display = up_command(&o).display();

        assert!(
            display.contains(" up -d --build") || display.contains(" --build"),
            "expected compose to rebuild its overlays, got: {display}"
        );
    }

    /// #1915: `--build` has to reach the compose child as the tag override, or
    /// the images it just built are not the images the stack runs.
    #[test]
    fn build_pins_every_published_image_to_the_locally_built_tag() {
        let mut o = opts(DEFAULT_COMPOSE_FILE);
        o.build = Some(BuildReach::Substitutes);

        let display = up_command(&o).display();

        assert!(
            display.contains(&format!("CURIE_BASE_TAG={SOURCE_IMAGE_TAG}")),
            "expected the source tag in the compose env, got: {display}"
        );
    }

    /// Without the flag nothing is pinned: a plain `local up` keeps pulling the
    /// published images, which is what a non-contributor wants.
    #[test]
    fn without_build_the_tag_is_left_to_compose() {
        let display = up_command(&opts(DEFAULT_COMPOSE_FILE)).display();

        assert!(!display.contains("CURIE_BASE_TAG"), "got: {display}");
    }

    /// `--minimal` starts no UI, so building one is minutes of pnpm for a
    /// container that never starts.
    #[test]
    fn minimal_skips_the_ui_it_never_starts() {
        let mut minimal = opts(DEFAULT_COMPOSE_FILE);
        minimal.minimal = true;
        minimal.build = Some(BuildReach::Substitutes);

        let names: Vec<&str> = source_images(&minimal).iter().map(|i| i.image).collect();

        assert_eq!(
            names,
            vec![
                "curie-api",
                "curie-worker",
                "curie-dispatcher",
                "curie-runner"
            ]
        );
        let mut full = opts(DEFAULT_COMPOSE_FILE);
        full.build = Some(BuildReach::Substitutes);
        let full_names: Vec<&str> = source_images(&full).iter().map(|i| i.image).collect();
        assert!(full_names.contains(&"curie-ui"));
    }

    /// Regression: the runner was the image left out, and it is the one that
    /// decides whether the AGENT runs this checkout. Without it `--build`
    /// rebuilt every platform service and the sandbox still ran the registry's
    /// runner, so a turn kept producing the OLD fake model's frames.
    #[test]
    fn the_runner_is_in_the_build_set() {
        let mut o = opts(DEFAULT_COMPOSE_FILE);
        o.build = Some(BuildReach::Substitutes);
        o.minimal = true;

        let names: Vec<&str> = source_images(&o).iter().map(|i| i.image).collect();

        assert!(names.contains(&"curie-runner"), "got {names:?}");
    }

    /// Regression: keying the build set on the `slack` PROFILE left
    /// `curie local message` failing with `No module named
    /// curie_channel_gateway.slack.enqueue_once`, because that verb runs a one-shot
    /// container from the dispatcher image on every invocation, profile or not.
    #[test]
    fn the_dispatcher_is_built_even_without_the_slack_profile() {
        let mut o = opts(DEFAULT_COMPOSE_FILE);
        o.build = Some(BuildReach::Substitutes);
        o.slack = false;

        let names: Vec<&str> = source_images(&o).iter().map(|i| i.image).collect();

        assert!(
            names.contains(&"curie-dispatcher"),
            "local message needs this image with no slack profile: {names:?}"
        );
    }

    /// Every image compose can pull under the override must be buildable here,
    /// or `--build` produces a stack that is partly source and partly registry
    /// -- the exact split #1915 is about.
    #[test]
    fn every_overridable_compose_image_is_in_the_build_set() {
        let compose = std::fs::read_to_string(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .parent()
                .unwrap()
                .join(DEFAULT_COMPOSE_FILE),
        )
        .expect("compose file");

        // Three forms carry an override, and missing one is how this test went
        // wrong twice: an `image:` line interpolating CURIE_BASE_TAG, the worker
        // overlay taking it as a build ARG for its own `FROM`, and the runner,
        // which is not a compose service at all -- the worker spawns it from
        // CURIE_RUNNER_IMAGE, on its own axis. All three are scanned, so an
        // image the stack can be pointed at cannot escape the build set.
        let overlay = std::fs::read_to_string(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .parent()
                .unwrap()
                .join("compose/worker-local.Dockerfile"),
        )
        .expect("worker overlay");

        fn interpolated_curie_image(line: &str) -> Option<&str> {
            if !line.contains("${") {
                return None;
            }
            let (_, image) = line.split_once("ghcr.io/curie-eng/")?;
            let name = image.split(':').next().unwrap_or_default();
            (!name.is_empty()).then_some(name)
        }

        assert_eq!(
            interpolated_curie_image(
                "image: ${CURIE_MAIL_IMAGE:-ghcr.io/curie-eng/curie-mail:latest}"
            ),
            Some("curie-mail"),
            "a new interpolation variable must be discovered without an allowlist"
        );

        let overridable: std::collections::BTreeSet<String> = compose
            .lines()
            .chain(overlay.lines())
            .filter_map(interpolated_curie_image)
            .map(str::to_string)
            .collect();

        let mut o = opts(DEFAULT_COMPOSE_FILE);
        o.build = Some(BuildReach::Substitutes);
        let buildable: std::collections::BTreeSet<String> = source_images(&o)
            .iter()
            .map(|i| i.image.to_string())
            .collect();

        assert_eq!(
            overridable, buildable,
            "compose can override these images but --build does not build them all"
        );
    }

    /// Regression, caught by CI rather than by reasoning: the runner is a
    /// SEPARATE axis from the published platform images, and coupling it to
    /// CURIE_BASE_TAG broke the e2e ladder.
    ///
    /// CI sets `CURIE_BASE_TAG=ci-local` for the platform images and builds its
    /// runner as a plain `curie-runner`, so making CURIE_RUNNER_IMAGE read that
    /// variable sent the worker looking for `curie-runner:ci-local`, which
    /// nothing had built. `--build` names the runner image outright instead.
    #[test]
    fn build_names_the_runner_image_without_borrowing_the_base_tag() {
        let mut o = opts(DEFAULT_COMPOSE_FILE);
        o.build = Some(BuildReach::Substitutes);

        let display = up_command(&o).display();

        assert!(
            display.contains(&format!(
                "CURIE_RUNNER_IMAGE={}",
                source_image_ref("curie-runner", SOURCE_IMAGE_TAG)
            )),
            "got: {display}"
        );
    }

    /// The other half: without `--build`, the runner variable is untouched, so a
    /// caller that sets CURIE_BASE_TAG for the platform images (CI does) keeps
    /// whatever runner it built.
    #[test]
    fn without_build_the_runner_image_is_left_alone() {
        let display = up_command(&opts(DEFAULT_COMPOSE_FILE)).display();

        assert!(!display.contains("CURIE_RUNNER_IMAGE"), "got: {display}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn run_blocking_command_succeeds_inside_multithread_tokio_runtime() {
        let mut cmd = std::process::Command::new("sh");
        cmd.args(["-c", "printf '{\"ok\":true}'"]);
        let output = run_blocking_command(cmd).expect("command should succeed");
        let parsed = parse_merged_compose_config_output(output).expect("valid JSON");
        assert_eq!(parsed["ok"], serde_json::json!(true));
    }
}
