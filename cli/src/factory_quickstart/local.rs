//! Local Docker Compose Software Factory quickstart (`curie factory quickstart --local`).
//!
//! Automates single-user local Software Factory setup against `curie local up`
//! and `DockerPublicationCluster` (ADR 0314) without requiring Kubernetes:
//! 1. Validates inputs and GitHub App credentials (or prints registration steps
//!    when `--app-id` / `--private-key-file` are omitted), and refuses another
//!    App than the one this stack's factory already uses.
//! 2. Preflights the GitHub App against the GitHub API to resolve the App slug
//!    and each repository's immutable numeric `project_id`, and ensures the
//!    trigger label exists.
//! 3. Writes the GitHub App key into the compose project's bundle volume via
//!    stdin (no host bind mount, never in argv or logs) and saves the factory
//!    settings, with the repositories it already served (`local_factory`).
//! 4. Starts the local Compose stack via `curie local up`, which reads them.
//! 5. Sets the agent's deadline, publication policy and budget, binds each
//!    repository's `github=<owner/repo>` surface, and deploys the bundle via
//!    `curie local deploy`.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Stdio;

use anyhow::{Context, Result};

use super::{
    budget_display, bundle_dir, check_agent_bindings, deploy_budget, deploy_output_tokens,
    github_bindings, kept_limits_line, limit_flags, quickstart_budget, quickstart_model,
    validate_agent_flags, validate_repos, CodeHostKind, HeldAgent, QuickstartOpts,
    QuickstartOutput, TrackerKind, DEFAULT_DEADLINE_SECONDS, POLL_INTAKE,
};
use crate::exit::CliError;
use crate::local_factory::{self, FactoryRepo, FactorySettings, KeyStep};
use crate::ui::DryRunPlan;

const LOCAL_CONTEXT: &str = "local";
/// How long the stack's API may take for one answer.
const API_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(20);

#[derive(Debug, Clone, PartialEq, Eq)]
struct LocalAppPreflight {
    slug: String,
    repos: Vec<FactoryRepo>,
}

/// Build the `curie local up` argument list for `--local` quickstart.
pub fn local_up_args(observability: bool, build: bool) -> Vec<String> {
    let mut args = vec!["local".into(), "up".into(), "--minimal".into()];
    if observability {
        args.push("--observability".into());
    }
    if build {
        args.push("--build".into());
    }
    args
}

/// Build the registration rerun steps when `--app-id` / `--private-key-file` are omitted.
pub fn local_registration_steps(opts: &QuickstartOpts) -> Vec<String> {
    let mut rerun = format!(
        "curie factory quickstart --local --repo {}",
        opts.repos.join(",")
    );
    if opts.agent != super::DEFAULT_AGENT {
        rerun.push_str(&format!(" --agent {}", opts.agent));
    }
    if let Some(label) = &opts.label {
        rerun.push_str(&format!(" --label {label}"));
    }
    if let Some(dir) = &opts.plugin_dir {
        rerun.push_str(&format!(" --plugin-dir {}", dir.display()));
    }
    if let Some(model) = &opts.model {
        rerun.push_str(&format!(" --model {model}"));
    }
    if let Some(seconds) = opts.execution_deadline_flag {
        rerun.push_str(&format!(" --execution-deadline {seconds}"));
    }
    for part in limit_flags(opts.budget_usd, opts.output_tokens) {
        rerun.push_str(&format!(" {part}"));
    }
    if opts.observability {
        rerun.push_str(" --observability");
    }
    if opts.build {
        rerun.push_str(" --build");
    }
    rerun.push_str(" --app-id <APP_ID> --private-key-file <PATH_TO_PEM>");

    vec![
        "Open the GitHub App registration URL above and create the App with Contents, Issues, and Pull requests (read & write) plus Metadata (read).".into(),
        "Generate and download the App's private key (.pem) file.".into(),
        format!(
            "Install the App on {}.",
            opts.repos.join(", ")
        ),
        format!("Rerun: {rerun}"),
    ]
}

pub fn validate_local_forge(forge: &super::ForgeFlags) -> Result<()> {
    if forge.code_host != CodeHostKind::Github || forge.tracker != TrackerKind::Github {
        return Err(CliError::usage(
            "--local currently supports GitHub only (--code-host github --tracker github)",
        )
        .with_fix("drop non-GitHub --code-host/--tracker flags, or use a Kubernetes cluster")
        .into());
    }
    Ok(())
}

fn validate_local_opts(opts: &QuickstartOpts) -> Result<()> {
    validate_local_forge(&opts.forge)?;
    validate_repos(&opts.repos)?;
    validate_agent_flags(&opts.agent, opts.label.as_deref())?;
    validate_limits(opts)
}

/// Refuse a limit the agent commands would refuse, before the stack changes.
fn validate_limits(opts: &QuickstartOpts) -> Result<()> {
    crate::commands::OverrideChange::resolve_execution_deadline(
        opts.execution_deadline_flag
            .map(|seconds| seconds.to_string()),
        false,
    )?;
    if let Some(budget) = opts.budget_usd {
        if !budget.is_finite() || budget <= 0.0 {
            return Err(crate::exit::usage(format!(
                "--budget must be a finite value greater than 0 (got {budget})"
            )));
        }
    }
    if let Some(tokens) = opts.output_tokens {
        if tokens == 0 || tokens > i32::MAX as u64 {
            return Err(crate::exit::usage(format!(
                "--output-tokens must be from 1 to {} (got {tokens})",
                i32::MAX
            )));
        }
    }
    Ok(())
}

fn read_and_validate_pem(path: &Path) -> Result<String> {
    let pem = std::fs::read_to_string(path).map_err(|err| {
        CliError::usage(format!(
            "cannot read --private-key-file {}: {err}",
            path.display()
        ))
    })?;
    if !crate::github_app::is_pem_private_key(&pem) {
        return Err(CliError::usage(format!(
            "--private-key-file {} is not a valid PEM private key",
            path.display()
        ))
        .into());
    }
    Ok(pem)
}

fn validate_app_id(app_id: &str) -> Result<String> {
    let trimmed = app_id.trim();
    if trimmed.is_empty() || !trimmed.bytes().all(|b| b.is_ascii_digit()) {
        return Err(CliError::usage("--app-id must be a numeric GitHub App ID").into());
    }
    Ok(trimmed.to_string())
}

fn github_api_base() -> String {
    std::env::var("CURIE_GITHUB_API_URL")
        .ok()
        .map(|s| s.trim().trim_end_matches('/').to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "https://api.github.com".into())
}

async fn preflight_github_app(
    app_id: &str,
    pem: &str,
    repos: &[String],
    label: &str,
) -> Result<LocalAppPreflight> {
    let api_base = github_api_base();
    let jwt = crate::github_app::sign_app_jwt(app_id, pem)?;
    let client = reqwest::Client::builder()
        .user_agent("curie-cli")
        .build()
        .context("building HTTP client for GitHub App preflight")?;

    let app_resp = client
        .get(format!("{api_base}/app"))
        .bearer_auth(&jwt)
        .header("Accept", "application/vnd.github+json")
        .send()
        .await
        .context("contacting GitHub API /app")?;
    if !app_resp.status().is_success() {
        return Err(CliError::failure(format!(
            "GitHub App authentication failed (HTTP {}): check --app-id and --private-key-file",
            app_resp.status().as_u16()
        ))
        .into());
    }
    let app_json: serde_json::Value = app_resp
        .json()
        .await
        .context("parsing GitHub /app response")?;
    let slug = app_json["slug"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| CliError::failure("GitHub /app response missing slug"))?
        .to_string();

    let mut resolved = Vec::with_capacity(repos.len());
    for repo in repos {
        let inst_resp = client
            .get(format!("{api_base}/repos/{repo}/installation"))
            .bearer_auth(&jwt)
            .header("Accept", "application/vnd.github+json")
            .send()
            .await
            .with_context(|| format!("checking GitHub App installation on {repo}"))?;
        if !inst_resp.status().is_success() {
            return Err(CliError::failure(format!(
                "GitHub App {slug} (id {app_id}) is not installed on {repo} (HTTP {})",
                inst_resp.status().as_u16()
            ))
            .with_fix(format!("install GitHub App {slug} on {repo} and rerun"))
            .into());
        }
        let inst_json: serde_json::Value = inst_resp
            .json()
            .await
            .with_context(|| format!("parsing installation response for {repo}"))?;
        let inst_id = inst_json["id"].as_u64().ok_or_else(|| {
            CliError::failure(format!("installation response for {repo} missing id"))
        })?;

        let tok_resp = client
            .post(format!(
                "{api_base}/app/installations/{inst_id}/access_tokens"
            ))
            .bearer_auth(&jwt)
            .header("Accept", "application/vnd.github+json")
            .send()
            .await
            .with_context(|| format!("minting installation token for {repo}"))?;
        if !tok_resp.status().is_success() {
            return Err(CliError::failure(format!(
                "failed to mint GitHub App installation token for {repo} (HTTP {})",
                tok_resp.status().as_u16()
            ))
            .into());
        }
        let tok_json: serde_json::Value = tok_resp
            .json()
            .await
            .context("parsing installation access token response")?;
        let token = tok_json["token"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| CliError::failure("installation access token response missing token"))?;

        let repo_resp = client
            .get(format!("{api_base}/repos/{repo}"))
            .bearer_auth(token)
            .header("Accept", "application/vnd.github+json")
            .send()
            .await
            .with_context(|| format!("reading GitHub repository metadata for {repo}"))?;
        if !repo_resp.status().is_success() {
            return Err(CliError::failure(format!(
                "failed to read repository {repo} (HTTP {})",
                repo_resp.status().as_u16()
            ))
            .into());
        }
        let repo_json: serde_json::Value = repo_resp
            .json()
            .await
            .with_context(|| format!("parsing repository metadata for {repo}"))?;
        let project_id = repo_json["id"]
            .as_u64()
            .ok_or_else(|| CliError::failure(format!("repository {repo} response missing id")))?
            .to_string();

        // Best-effort trigger label creation (422 already_exists is fine).
        let _ = client
            .post(format!("{api_base}/repos/{repo}/labels"))
            .bearer_auth(token)
            .header("Accept", "application/vnd.github+json")
            .json(&serde_json::json!({
                "name": label,
                "description": "Curie Software Factory trigger",
            }))
            .send()
            .await;

        resolved.push(FactoryRepo {
            path: repo.clone(),
            project_id,
        });
    }

    Ok(LocalAppPreflight {
        slug,
        repos: resolved,
    })
}

fn docker_failure(step: &str, output: &std::process::Output) -> anyhow::Error {
    CliError::failure(format!(
        "{step} failed: {}",
        String::from_utf8_lossy(&output.stderr).trim()
    ))
    .into()
}

/// Write the App key into `project`'s bundle volume, next to the earlier one.
fn save_app_key(project: &str, pem: &str) -> Result<()> {
    let create = std::process::Command::new("docker")
        .args(local_factory::key_volume_args(project))
        .output()
        .context("running docker volume create")?;
    if !create.status.success() {
        return Err(docker_failure("creating the bundle volume", &create));
    }
    run_key_step(project, KeyStep::Save, pem)
}

/// Run `step` on the App key in the volume. A key travels on stdin.
fn run_key_step(project: &str, step: KeyStep, input: &str) -> Result<()> {
    let mut child = std::process::Command::new("docker")
        .args(local_factory::key_args(project, step))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("starting the docker helper for the GitHub App key")?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin
            .write_all(input.as_bytes())
            .context("writing the GitHub App key to the docker helper")?;
    }
    let output = child
        .wait_with_output()
        .context("waiting for the docker helper for the GitHub App key")?;
    if !output.status.success() {
        return Err(docker_failure(
            "changing the GitHub App key in the bundle volume",
            &output,
        ));
    }
    Ok(())
}

fn run_curie_child(args: &[String], step: &str) -> Result<()> {
    let program = std::env::current_exe().map_err(|err| {
        CliError::failure(format!("cannot locate curie binary to run {step}: {err}"))
    })?;
    let mut cmd = std::process::Command::new(&program);
    cmd.args(args);
    let output = cmd
        .output()
        .with_context(|| format!("running `curie {}` for {step}", args.join(" ")))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
        let detail = if !stderr.is_empty() { stderr } else { stdout };
        return Err(CliError::failure(format!(
            "`curie {}` failed during {step}: {detail}",
            args.join(" ")
        ))
        .into());
    }
    Ok(())
}

fn prepare_local_bundle(opts: &QuickstartOpts) -> Result<PathBuf> {
    if let Some(dir) = &opts.plugin_dir {
        return Ok(dir.clone());
    }
    let out = bundle_dir(LOCAL_CONTEXT, LOCAL_CONTEXT, &opts.agent);
    if out.exists() {
        std::fs::remove_dir_all(&out).with_context(|| {
            format!("clearing previous local bundle directory {}", out.display())
        })?;
    }
    if let Some(parent) = out.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("creating bundle parent directory {}", parent.display()))?;
    }
    let render_args = vec![
        "example".into(),
        "dark-factory".into(),
        "render".into(),
        "--out".into(),
        out.display().to_string(),
    ];
    run_curie_child(&render_args, "render dark-factory bundle")?;

    // On a dev source build, `render` emits no `connectors.lock.yaml` because no
    // published runner layer exists for the dev version; fall back to the platform
    // runner image so `curie local deploy` succeeds cleanly.
    if !out.join("connectors.lock.yaml").exists() && out.join("connectors.yaml").exists() {
        std::fs::write(out.join("connectors.yaml"), "connectors: {}\n").with_context(|| {
            format!(
                "updating {} to use the platform runner image",
                out.join("connectors.yaml").display()
            )
        })?;
    }
    Ok(out)
}

/// The `curie local` argvs that set `agent`'s limits and policy, each with its
/// step. They touch this agent only. A new agent is `approve`, and the bundle
/// upload refuses a tracker result until the policy is `auto`, so they run
/// before it.
fn agent_settings(
    agent: &str,
    model: Option<&str>,
    deadline_seconds: u32,
    budget_usd: f64,
    output_tokens: u64,
) -> Vec<(Vec<String>, &'static str)> {
    let local = |verb: &str, extra: &[&str]| -> Vec<String> {
        ["local", verb, agent]
            .iter()
            .chain(extra)
            .map(|part| part.to_string())
            .collect()
    };
    let deadline = deadline_seconds.to_string();
    let mut overrides = vec!["--execution-deadline", &deadline];
    if let Some(model) = model {
        overrides.extend(["--model", model]);
    }
    vec![
        (
            local("overrides", &overrides),
            "set the agent's execution deadline",
        ),
        (
            local("publication-policy", &["--policy", "auto"]),
            "enable automatic publication policy",
        ),
        (
            local(
                "budget",
                &[
                    "--limit",
                    &budget_display(budget_usd),
                    "--output-tokens",
                    &output_tokens.to_string(),
                ],
            ),
            "set the agent's budget",
        ),
    ]
}

/// The factory `project` already runs: the saved settings, or those of an API
/// container an earlier quickstart started without saving them. A factory set up
/// by hand is refused, because this run would replace its configuration.
async fn existing_factory(project: &str) -> Result<Option<FactorySettings>> {
    if let Some(saved) = local_factory::load_settings(project)? {
        return Ok(Some(saved));
    }
    let Some(env) = crate::local::api_container_env(project).await? else {
        return Ok(None);
    };
    if env
        .get(local_factory::FORGES_ENV)
        .is_none_or(String::is_empty)
    {
        return Ok(None);
    }
    FactorySettings::from_api_env(&env)
        .map(Some)
        .ok_or_else(|| {
            let fix = "Run `curie local down` first if quickstart should replace it";
            CliError::usage(format!(
            "this local stack already runs a Software Factory that quickstart did not set up. {fix}"
        ))
            .with_fix(fix)
            .into()
        })
}

/// One stack serves one GitHub App: its key and its mention are shared by every
/// repository on the stack.
fn refuse_another_app(held: Option<&FactorySettings>, app_id: &str) -> Result<()> {
    let Some(held) = held.filter(|held| held.app_id() != app_id) else {
        return Ok(());
    };
    let fix = format!(
        "Rerun with --app-id {} and its key, or remove this stack and its data first with `curie local down --wipe`",
        held.app_id()
    );
    Err(CliError::usage(format!(
        "this local stack's Software Factory uses GitHub App {}, not {app_id}. Nothing was changed. {fix}",
        held.app_id()
    ))
    .with_fix(fix)
    .into())
}

/// The model the deployed agent runs, which decides its default budget, as far
/// as this shell shows it. Also says when a later start would lose the key.
fn planned_model(opts: &QuickstartOpts) -> Result<String> {
    let ui = crate::ui::ui();
    let set = |name: &str| std::env::var(name).ok().filter(|value| !value.is_empty());
    let shell = crate::local::CREDENTIAL_ENV_VARS
        .iter()
        .find_map(|name| set(name).map(|value| (name.to_string(), value)));
    let key = match shell {
        Some((name, value)) => {
            if !crate::secrets::is_saved(&name)? {
                ui.note(&format!(
                    "{name} comes from this shell. Save it with `curie secrets set {name}`, or a later `curie local up` in another shell runs without a model."
                ));
            }
            Some((name, value))
        }
        None => crate::commands::load_model_credentials_from_secret_store()?
            .into_iter()
            .next(),
    };
    if key.is_none() {
        ui.warn(
            "No model credential is set, so the factory runs the fake model and cannot do real work. Save one with `curie secrets set CURIE_CREDENTIALS` and run `curie local up`.",
        );
    }
    // The two SDK names hold Anthropic credentials whatever they start with.
    let credential = key.map(|(name, value)| match name.as_str() {
        "CURIE_CREDENTIALS" => value,
        _ => "sk-ant-".to_string(),
    });
    let model = opts.model.clone().or_else(|| set("CURIE_MODEL"));
    Ok(quickstart_model(model.as_deref(), credential.as_deref()))
}

fn repo_paths(repos: &[FactoryRepo]) -> Vec<String> {
    repos.iter().map(|repo| repo.path.clone()).collect()
}

fn dry_run_lines(
    opts: &QuickstartOpts,
    project: &str,
    held: Option<&FactorySettings>,
    app_id: &str,
    pem_path: &Path,
    label: &str,
) -> Vec<String> {
    let up = local_up_args(opts.observability, opts.build);
    let bundle_display = opts
        .plugin_dir
        .as_ref()
        .map(|p| p.display().to_string())
        .unwrap_or_else(|| {
            bundle_dir(LOCAL_CONTEXT, LOCAL_CONTEXT, &opts.agent)
                .display()
                .to_string()
        });
    let first_repo = opts.repos.first().cloned().unwrap_or_default();
    let mut allowlist = held
        .map(|held| repo_paths(&held.repos()))
        .unwrap_or_default();
    for repo in &opts.repos {
        if !allowlist
            .iter()
            .any(|known| known.eq_ignore_ascii_case(repo))
        {
            allowlist.push(repo.clone());
        }
    }
    let mut lines = vec![
        format!(
            "preflight GitHub App {app_id} (key {}) for {}",
            pem_path.display(),
            opts.repos.join(", ")
        ),
        format!(
            "seed GitHub App PEM into Docker volume {} at {}",
            local_factory::key_volume(project),
            local_factory::KEY_CONTAINER_PATH
        ),
        format!(
            "save the factory settings for later starts: GitHub App {app_id}, intake {POLL_INTAKE}, repositories {}",
            allowlist.join(", ")
        ),
        format!("curie {}", up.join(" ")),
    ];
    let model = opts
        .model
        .as_deref()
        .unwrap_or(super::ANTHROPIC_DEFAULT_MODEL);
    lines.extend(
        agent_settings(
            &opts.agent,
            opts.model.as_deref(),
            opts.execution_deadline_seconds,
            quickstart_budget(opts.budget_usd, model),
            opts.output_tokens
                .unwrap_or(super::DEFAULT_OUTPUT_TOKENS_PER_RUN),
        )
        .into_iter()
        .map(|(args, _)| format!("curie {}", args.join(" "))),
    );
    if opts.execution_deadline_flag.is_none() {
        lines.push(
            "without --execution-deadline, an agent that already has a deadline keeps it".into(),
        );
    }
    lines.extend(kept_limits_line(&limit_flags(
        opts.budget_usd,
        opts.output_tokens,
    )));
    for repo in &opts.repos {
        lines.push(format!(
            "curie {}",
            surface_args(&opts.agent, repo, opts.label.as_deref()).join(" ")
        ));
    }
    lines.push(format!(
        "curie local deploy --plugin-dir {bundle_display} --agent {} --env prod --repo {first_repo}",
        opts.agent
    ));
    lines.push(format!(
        "ensure trigger label {label} exists on {}",
        opts.repos.join(", ")
    ));
    lines
}

fn surface_args(agent: &str, repo: &str, label: Option<&str>) -> Vec<String> {
    let mut args = vec![
        "local".into(),
        "surfaces".into(),
        agent.into(),
        "--add".into(),
        format!("github={repo}"),
    ];
    if let Some(label) = label {
        args.extend(["--label".into(), label.into()]);
    }
    args
}

/// Refuse a `CURIE_API_URL` that is not this stack's own API. Every step below
/// writes to that URL, and the first ones send the stack's key.
fn refuse_another_api(stack_url: &str) -> Result<()> {
    // `localhost` and `127.0.0.1` are the same API, so the port decides.
    let same = |a: &str, b: &str| match (reqwest::Url::parse(a), reqwest::Url::parse(b)) {
        (Ok(a), Ok(b)) => {
            a.scheme() == b.scheme()
                && a.port_or_known_default() == b.port_or_known_default()
                && a.path() == b.path()
        }
        _ => false,
    };
    let chosen = std::env::var("CURIE_API_URL")
        .ok()
        .filter(|url| !url.is_empty())
        .unwrap_or_else(|| stack_url.to_string());
    if crate::api::is_loopback_destination(&chosen) && same(&chosen, stack_url) {
        return Ok(());
    }
    let fix = "Unset CURIE_API_URL and rerun";
    Err(CliError::usage(format!(
        "CURIE_API_URL in this shell is not the API of the local stack, which --local sets up. {fix}"
    ))
    .with_fix(fix)
    .into())
}

/// A client for the stack's API. [`crate::api::ApiClient::new`] adds the key the
/// stack has now, and only for a loopback URL.
fn stack_client(api_url: &str) -> Result<crate::api::ApiClient> {
    let key = std::env::var("CURIE_API_KEY")
        .ok()
        .filter(|key| !key.is_empty());
    let key = key.as_deref().unwrap_or(crate::message::DEFAULT_API_KEY);
    crate::api::ApiClient::new(api_url, key)
}

/// The answer of the stack's API. The client itself waits without end for one
/// that accepts the connection and never answers.
async fn answer<T>(request: impl std::future::Future<Output = Result<T>>) -> Result<T> {
    tokio::time::timeout(API_TIMEOUT, request)
        .await
        .map_err(|_| {
            CliError::failure(format!(
                "the local stack's API did not answer within {} seconds",
                API_TIMEOUT.as_secs()
            ))
        })?
}

/// The bindings `opts` asks for, checked against those of every agent.
fn check_bindings(agents: Vec<crate::api::Agent>, opts: &QuickstartOpts) -> Result<()> {
    check_agent_bindings(
        "local",
        &opts.agent,
        opts.label.as_deref(),
        Some(crate::factory_app::DEFAULT_LABEL),
        &opts.repos,
        &github_bindings(agents),
    )
}

/// The deadline the agent of `opts` gets: the flag, else the one it has.
fn agent_deadline(opts: &QuickstartOpts, agents: &[crate::api::Agent]) -> u32 {
    let held = agents
        .iter()
        .find(|agent| agent.name == opts.agent)
        .and_then(|agent| agent.execution_deadline_seconds);
    opts.execution_deadline_flag
        .or(held)
        .unwrap_or(opts.execution_deadline_seconds)
}

/// The limits the agent has in the end.
struct AgentLimits {
    deadline_seconds: u32,
    budget_usd: f64,
    output_tokens: u64,
}

/// Put the settings and the key back as they were before a failed run, and
/// restart the stack on them when this run had begun to start it: a start that
/// failed can leave containers on the new settings.
fn restore_factory(
    opts: &QuickstartOpts,
    project: &str,
    earlier: Option<&FactorySettings>,
    starting: bool,
) -> Result<()> {
    run_key_step(project, KeyStep::Restore, "")?;
    local_factory::save_settings(project, earlier)?;
    if starting || earlier.is_some() {
        run_curie_child(
            &local_up_args(opts.observability, false),
            "restart the local stack on its earlier settings",
        )?;
    }
    Ok(())
}

/// Set the agent's limits and policy, bind its repositories and deploy `bundle`
/// to it. An error puts the agent back as it was.
async fn set_up_agent(
    client: &crate::api::ApiClient,
    opts: &QuickstartOpts,
    run_ceiling_seconds: u32,
    model: &str,
    bundle: &Path,
) -> Result<AgentLimits> {
    let agents = answer(client.list_agents()).await?;
    // The API may not have answered before the start.
    let deadline_seconds = agent_deadline(opts, &agents);
    local_factory::check_run_limits(run_ceiling_seconds, deadline_seconds)?;
    let earlier = agents
        .iter()
        .find(|agent| agent.name == opts.agent)
        .cloned();
    check_bindings(agents, opts)?;
    let Some(earlier) = earlier else {
        // A create that loses against another one is refused, so an agent that
        // is removed below is always this run's own.
        let binding = super::github::initial_binding(&opts.repos, None, opts.label.as_deref());
        let agent = answer(client.create_agent(&opts.agent, binding, Some(&opts.repos[0]))).await?;
        let held = HeldAgent {
            agent,
            max_usd: None,
            max_output_tokens: None,
        };
        let outcome = deploy_agent(opts, &held, deadline_seconds, model, bundle);
        if outcome.is_err() {
            report_undo(opts, answer(client.delete_agent(&held.agent.id)).await);
        }
        return outcome;
    };
    let budget = answer(client.get_budget(&earlier.id)).await?;
    let held = HeldAgent {
        agent: earlier,
        max_usd: budget.max_usd_per_day,
        max_output_tokens: budget.max_output_tokens_per_run,
    };
    let outcome = deploy_agent(opts, &held, deadline_seconds, model, bundle);
    if outcome.is_err() {
        report_undo(opts, put_agent_back(client, &held).await);
    }
    outcome
}

fn report_undo(opts: &QuickstartOpts, undo: Result<()>) {
    if let Err(error) = undo {
        crate::ui::ui().warn(&format!(
            "Agent {} could not be put back as it was: {error:#}",
            opts.agent
        ));
    }
}

/// The steps that change the agent. The deploy is the last one, so a step that
/// fails never leaves a new version behind.
fn deploy_agent(
    opts: &QuickstartOpts,
    held: &HeldAgent,
    deadline_seconds: u32,
    model: &str,
    bundle: &Path,
) -> Result<AgentLimits> {
    let planned_budget = quickstart_budget(opts.budget_usd, model);
    let limits = AgentLimits {
        deadline_seconds,
        budget_usd: deploy_budget(opts.budget_usd, planned_budget, held),
        output_tokens: deploy_output_tokens(opts.output_tokens, held),
    };
    for (args, step) in agent_settings(
        &opts.agent,
        opts.model.as_deref(),
        limits.deadline_seconds,
        limits.budget_usd,
        limits.output_tokens,
    ) {
        run_curie_child(&args, step)?;
    }
    for repo in &opts.repos {
        let bound =
            held.agent.channels.iter().any(|channel| {
                channel.kind == "github" && channel.address.eq_ignore_ascii_case(repo)
            });
        if !bound {
            let args = surface_args(&opts.agent, repo, opts.label.as_deref());
            run_curie_child(&args, "bind GitHub surface")?;
        }
    }
    let deploy_args = vec![
        "local".into(),
        "deploy".into(),
        "--plugin-dir".into(),
        bundle.display().to_string(),
        "--agent".into(),
        opts.agent.clone(),
        "--env".into(),
        "prod".into(),
        "--repo".into(),
        opts.repos[0].clone(),
    ];
    run_curie_child(&deploy_args, "deploy local factory agent")?;
    Ok(limits)
}

/// Give an agent its model, deadline, policy, limits and repositories back, so a
/// failed run does not let it publish on its own or work elsewhere.
async fn put_agent_back(client: &crate::api::ApiClient, held: &HeldAgent) -> Result<()> {
    let agent = &held.agent;
    let earlier = crate::api_requests::AgentUpdate {
        model: Some(agent.model.clone()),
        execution_deadline_seconds: Some(agent.execution_deadline_seconds),
        publication_policy: Some(agent.publication_policy.clone()),
        ..Default::default()
    };
    let now = answer(client.update_agent(&agent.id, &earlier)).await?;
    let budget = crate::api::BudgetConfig {
        max_output_tokens_per_run: held.max_output_tokens,
        max_usd_per_run: None,
        max_usd_per_day: held.max_usd,
    };
    answer(client.set_budget(&agent.id, &budget)).await?;
    for added in now.channels.iter().filter(|channel| {
        !agent
            .channels
            .iter()
            .any(|known| known.kind == channel.kind && known.address == channel.address)
    }) {
        let adapter = added.adapter.as_deref();
        answer(client.remove_agent_channel(&agent.id, &added.kind, &added.address, adapter))
            .await?;
    }
    Ok(())
}

pub(super) async fn quickstart(opts: QuickstartOpts) -> Result<QuickstartOutput> {
    validate_local_opts(&opts)?;

    let (Some(raw_app_id), Some(pem_path)) = (&opts.app_id, &opts.private_key_file) else {
        let app_name = crate::factory_app::random_app_name();
        let url = crate::factory_app::registration_url(opts.org.as_deref(), &app_name);
        let steps = local_registration_steps(&opts);
        if opts.dry_run {
            let mut lines = vec![format!("GitHub App registration URL: {url}")];
            lines.extend(steps);
            return Ok(QuickstartOutput::DryRun(DryRunPlan { lines }));
        }
        return Ok(QuickstartOutput::Registration {
            context: LOCAL_CONTEXT.into(),
            url,
            steps,
            kind_cluster: None,
        });
    };

    let app_id = validate_app_id(raw_app_id)?;
    let pem = read_and_validate_pem(pem_path)?;
    let effective_label = opts
        .label
        .clone()
        .unwrap_or_else(|| crate::factory_app::DEFAULT_LABEL.to_string());

    local_factory::refuse_shell_config()?;
    let resources = crate::local::current_resources()?;
    refuse_another_api(&resources.api_url)?;
    let project = resources.project.as_str();
    let held = if opts.dry_run {
        local_factory::load_settings(project)?
    } else {
        crate::ops::require_on_path("docker")?;
        existing_factory(project).await?
    };
    refuse_another_app(held.as_ref(), &app_id)?;
    let client = stack_client(&resources.api_url)?;
    // A stack that is down has no answer yet. What needs one is checked again
    // after the start, where there must be one.
    let agents = match opts.dry_run {
        true => None,
        false => answer(client.list_agents()).await.ok(),
    };
    let planned_deadline = agent_deadline(&opts, agents.as_deref().unwrap_or_default());
    let run_ceiling_seconds = held
        .as_ref()
        .map_or(0, |held| held.run_ceiling_seconds)
        .max(planned_deadline)
        .max(DEFAULT_DEADLINE_SECONDS);
    // The agent of a stopped factory may have a shorter deadline of its own.
    let certain = opts.dry_run
        || agents.is_some()
        || held.is_none()
        || opts.execution_deadline_flag.is_some();
    let needed = if certain { planned_deadline } else { 0 };
    local_factory::check_run_limits(run_ceiling_seconds, needed)?;

    if opts.dry_run {
        return Ok(QuickstartOutput::DryRun(DryRunPlan {
            lines: dry_run_lines(
                &opts,
                project,
                held.as_ref(),
                &app_id,
                pem_path,
                &effective_label,
            ),
        }));
    }

    if let Some(agents) = agents {
        check_bindings(agents, &opts)?;
    }
    let model = planned_model(&opts)?;
    let bundle = prepare_local_bundle(&opts)?;
    crate::scaffold::read_manifest(&bundle)?;
    let preflight = preflight_github_app(&app_id, &pem, &opts.repos, &effective_label).await?;
    let held_repos = held
        .as_ref()
        .map(FactorySettings::repos)
        .unwrap_or_default();
    let repos = local_factory::merge_repos(held_repos, &preflight.repos);
    // `--label` belongs to this agent's surfaces. The factory's own label stays
    // the default one, which another agent's label-less surface is served by.
    let settings = FactorySettings::new(
        &app_id,
        &preflight.slug,
        crate::factory_app::DEFAULT_LABEL,
        &repos,
        run_ceiling_seconds,
    );

    // From here on an error puts everything back.
    let (mut changed, mut starting) = (false, false);
    let outcome = async {
        save_app_key(project, &pem)?;
        changed = true;
        local_factory::save_settings(project, Some(&settings))?;
        let up_args = local_up_args(opts.observability, opts.build);
        starting = true;
        run_curie_child(&up_args, "start local Docker Compose stack")?;
        // The first start of a stack makes its key, so the client is made again.
        let client = stack_client(&resources.api_url)?;
        set_up_agent(&client, &opts, run_ceiling_seconds, &model, &bundle).await
    }
    .await;
    let limits = match outcome {
        Ok(limits) => limits,
        Err(error) if !changed => return Err(error),
        Err(error) => {
            match restore_factory(&opts, project, held.as_ref(), starting) {
                Ok(()) => crate::ui::ui().note(
                    "The local stack is back on the Software Factory settings it had before.",
                ),
                Err(restore) => crate::ui::ui().warn(&format!(
                    "Going back to the earlier Software Factory settings failed too: {restore:#}"
                )),
            }
            return Err(error);
        }
    };
    if let Err(error) = run_key_step(project, KeyStep::Accept, "") {
        crate::ui::ui().warn(&format!(
            "The earlier GitHub App key is still in the stack's volume, next to the new one: {error:#}"
        ));
    }

    Ok(QuickstartOutput::Ready {
        context: LOCAL_CONTEXT.into(),
        repo: opts.repos.join(","),
        intake: POLL_INTAKE.into(),
        app_id,
        mention: format!("@{}", preflight.slug),
        slug: preflight.slug,
        mention_inferred: false,
        repos: repo_paths(&repos),
        label: crate::factory_app::DEFAULT_LABEL.into(),
        label_inferred: true,
        runner_image: None,
        agent: opts.agent,
        trigger_label: opts.label,
        effective_label,
        deadline_seconds: limits.deadline_seconds,
        budget_usd: limits.budget_usd,
        output_tokens: limits.output_tokens,
        credit_remaining_usd: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_up_args_respects_observability_and_build_flags() {
        assert_eq!(
            local_up_args(false, false),
            vec!["local", "up", "--minimal"]
        );
        assert_eq!(
            local_up_args(true, false),
            vec!["local", "up", "--minimal", "--observability"]
        );
        assert_eq!(
            local_up_args(false, true),
            vec!["local", "up", "--minimal", "--build"]
        );
        assert_eq!(
            local_up_args(true, true),
            vec!["local", "up", "--minimal", "--observability", "--build"]
        );
    }

    #[test]
    fn validate_app_id_accepts_digits_and_rejects_non_numeric() {
        assert_eq!(validate_app_id("5704426").unwrap(), "5704426");
        assert!(validate_app_id("").is_err());
        assert!(validate_app_id("abc").is_err());
        assert!(validate_app_id("123-45").is_err());
    }
}
