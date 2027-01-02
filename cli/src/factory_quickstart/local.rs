//! Local Docker Compose Software Factory quickstart (`curie factory quickstart --local`).
//!
//! Automates single-user local Software Factory setup against `curie local up`
//! and `DockerPublicationCluster` (ADR 0314) without requiring Kubernetes:
//! 1. Validates inputs and GitHub App credentials (or prints registration steps
//!    when `--app-id` / `--private-key-file` are omitted).
//! 2. Preflights the GitHub App against the GitHub API to resolve the App slug
//!    and each repository's immutable numeric `project_id`, and ensures the
//!    trigger label exists.
//! 3. Seeds the GitHub App PEM into the `curie_curie_bundles` Docker volume via
//!    stdin (no host bind mount, never in argv or logs).
//! 4. Starts the local Compose stack via `curie local up` with factory polling
//!    and `CURIE_FORGES` configured.
//! 5. Deploys the agent bundle via `curie local deploy`, binds each repository's
//!    `github=<owner/repo>` surface, and sets `publication-policy auto`.

use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Stdio;

use anyhow::{Context, Result};

use super::{
    bundle_dir, validate_agent_flags, validate_repos, CodeHostKind, QuickstartOpts,
    QuickstartOutput, TrackerKind, POLL_INTAKE,
};
use crate::exit::CliError;
use crate::ui::DryRunPlan;

/// Fixed container path inside `curie_curie_bundles` where the local quickstart
/// seeds the GitHub App PEM for `curie-api`'s `CURIE_FORGES`.
pub const LOCAL_PEM_CONTAINER_PATH: &str = "/var/lib/curie/bundles/.curie-factory-github-app.pem";
const LOCAL_PEM_VOLUME_NAME: &str = "curie_curie_bundles";
const LOCAL_PEM_FILENAME: &str = ".curie-factory-github-app.pem";
const LOCAL_CONTEXT: &str = "local";
const LOCAL_POLL_WEBHOOK_SECRET: &str = "local-poll-unused-secret";
const LOCAL_POLL_INTERVAL_S: u64 = 15;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedLocalRepo {
    pub path: String,
    pub project_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct LocalAppPreflight {
    slug: String,
    repos: Vec<ResolvedLocalRepo>,
}

/// Pure builder for the `CURIE_FORGES` JSON passed to `curie-api` in `--local` mode.
pub fn build_local_forges_json(
    app_id: &str,
    slug: &str,
    label: &str,
    repos: &[ResolvedLocalRepo],
) -> String {
    let bindings: Vec<serde_json::Value> = repos
        .iter()
        .map(|repo| {
            let alias = repo.path.replace('/', "-");
            serde_json::json!({
                "name": alias,
                "tracker": "github",
                "tracker_scope_id": repo.project_id,
                "repos": [
                    {
                        "alias": alias,
                        "code_host": "github",
                        "project_id": repo.project_id,
                        "path": repo.path,
                    }
                ]
            })
        })
        .collect();
    let doc = serde_json::json!({
        "code_hosts": [
            {
                "name": "github",
                "kind": "github",
                "host": "github.com",
                "api_url": "https://api.github.com",
                "credential": {
                    "type": "github_app",
                    "app_id": app_id,
                    "private_key_file": LOCAL_PEM_CONTAINER_PATH,
                }
            }
        ],
        "trackers": [
            {
                "name": "github",
                "kind": "github",
                "host": "github.com",
                "api_url": "https://api.github.com",
                "credential": {
                    "type": "github_app",
                    "app_id": app_id,
                    "private_key_file": LOCAL_PEM_CONTAINER_PATH,
                },
                "label": label,
                "mention": slug,
                "poll_interval_s": LOCAL_POLL_INTERVAL_S,
            }
        ],
        "bindings": bindings,
    });
    doc.to_string()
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

        resolved.push(ResolvedLocalRepo {
            path: repo.clone(),
            project_id,
        });
    }

    Ok(LocalAppPreflight {
        slug,
        repos: resolved,
    })
}

/// Build the `docker run` arguments that stream the GitHub App PEM into the
/// shared Docker volume via stdin without binding any client host path.
pub fn pem_seed_run_args() -> Vec<String> {
    let seed_cmd =
        format!("cat >/mnt/{LOCAL_PEM_FILENAME} && chmod 0644 /mnt/{LOCAL_PEM_FILENAME}");
    vec![
        "run".into(),
        "--rm".into(),
        "-i".into(),
        "--network".into(),
        "none".into(),
        "--mount".into(),
        format!("type=volume,src={LOCAL_PEM_VOLUME_NAME},dst=/mnt"),
        "alpine".into(),
        "sh".into(),
        "-c".into(),
        seed_cmd,
    ]
}

fn seed_pem_into_docker_volume(pem: &str) -> Result<()> {
    let create = std::process::Command::new("docker")
        .args(["volume", "create", LOCAL_PEM_VOLUME_NAME])
        .output()
        .context("running docker volume create")?;
    if !create.status.success() {
        return Err(CliError::failure(format!(
            "docker volume create {LOCAL_PEM_VOLUME_NAME} failed: {}",
            String::from_utf8_lossy(&create.stderr).trim()
        ))
        .into());
    }

    let mut child = std::process::Command::new("docker")
        .args(pem_seed_run_args())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("spawning docker helper to seed GitHub App PEM")?;

    if let Some(mut stdin) = child.stdin.take() {
        stdin
            .write_all(pem.as_bytes())
            .context("writing PEM to docker helper stdin")?;
    }
    let output = child
        .wait_with_output()
        .context("waiting for docker PEM seed helper")?;
    if !output.status.success() {
        return Err(CliError::failure(format!(
            "failed to seed GitHub App PEM into {LOCAL_PEM_VOLUME_NAME}: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ))
        .into());
    }
    Ok(())
}

fn run_curie_child(
    args: &[String],
    extra_env: &BTreeMap<String, String>,
    step: &str,
) -> Result<()> {
    let program = std::env::current_exe().map_err(|err| {
        CliError::failure(format!("cannot locate curie binary to run {step}: {err}"))
    })?;
    let mut cmd = std::process::Command::new(&program);
    cmd.args(args);
    for (k, v) in extra_env {
        cmd.env(k, v);
    }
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
    run_curie_child(&render_args, &BTreeMap::new(), "render dark-factory bundle")?;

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

fn dry_run_lines(opts: &QuickstartOpts, app_id: &str, pem_path: &Path, label: &str) -> Vec<String> {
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
    let mut lines = vec![
        format!(
            "preflight GitHub App {app_id} (key {}) for {}",
            pem_path.display(),
            opts.repos.join(", ")
        ),
        format!(
            "seed GitHub App PEM into Docker volume {LOCAL_PEM_VOLUME_NAME} at {LOCAL_PEM_CONTAINER_PATH}"
        ),
        format!(
            "curie {} (FACTORY_ENABLED=true FACTORY_INTAKE={POLL_INTAKE} GITHUB_REPO_ALLOWLIST={} CURIE_FORGES=<generated>)",
            up.join(" "),
            serde_json::to_string(&opts.repos).unwrap_or_default()
        ),
        format!(
            "curie local deploy --plugin-dir {bundle_display} --agent {} --env prod --repo {first_repo}",
            opts.agent
        ),
    ];
    for repo in &opts.repos {
        let mut line = format!("curie local surfaces {} --add github={repo}", opts.agent);
        if let Some(explicit_label) = &opts.label {
            line.push_str(&format!(" --label {explicit_label}"));
        }
        lines.push(line);
    }
    lines.push(format!(
        "curie local publication-policy {} --policy auto",
        opts.agent
    ));
    lines.push(format!(
        "ensure trigger label {label} exists on {}",
        opts.repos.join(", ")
    ));
    lines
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

    if opts.dry_run {
        return Ok(QuickstartOutput::DryRun(DryRunPlan {
            lines: dry_run_lines(&opts, &app_id, pem_path, &effective_label),
        }));
    }

    let preflight = preflight_github_app(&app_id, &pem, &opts.repos, &effective_label).await?;
    let forges_json =
        build_local_forges_json(&app_id, &preflight.slug, &effective_label, &preflight.repos);

    seed_pem_into_docker_volume(&pem)?;

    let mut up_env = BTreeMap::new();
    up_env.insert("FACTORY_ENABLED".into(), "true".into());
    up_env.insert("FACTORY_INTAKE".into(), POLL_INTAKE.into());
    up_env.insert(
        "GITHUB_WEBHOOK_SECRET".into(),
        LOCAL_POLL_WEBHOOK_SECRET.into(),
    );
    up_env.insert(
        "GITHUB_REPO_ALLOWLIST".into(),
        serde_json::to_string(&opts.repos)?,
    );
    up_env.insert("GITHUB_APP_ID".into(), app_id.clone());
    up_env.insert("GITHUB_APP_PRIVATE_KEY".into(), pem);
    up_env.insert("CURIE_FORGES".into(), forges_json);
    up_env.insert(
        "CURIE_DELIVERY_BUDGET_S".into(),
        opts.execution_deadline_seconds.to_string(),
    );
    if let Some(model) = &opts.model {
        up_env.insert("CURIE_MODEL".into(), model.clone());
    }

    let up_args = local_up_args(opts.observability, opts.build);
    run_curie_child(&up_args, &up_env, "start local Docker Compose stack")?;

    let bundle = prepare_local_bundle(&opts)?;
    let first_repo = opts.repos[0].clone();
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
        first_repo.clone(),
    ];
    run_curie_child(&deploy_args, &BTreeMap::new(), "deploy local factory agent")?;

    for repo in &opts.repos {
        let mut surface_args = vec![
            "local".into(),
            "surfaces".into(),
            opts.agent.clone(),
            "--add".into(),
            format!("github={repo}"),
        ];
        if let Some(explicit_label) = &opts.label {
            surface_args.extend(["--label".into(), explicit_label.clone()]);
        }
        // Ignore 409 conflict when re-running against an already-bound surface.
        if let Err(err) = run_curie_child(&surface_args, &BTreeMap::new(), "bind GitHub surface") {
            let msg = format!("{err:#}");
            if !msg.contains("409") && !msg.to_ascii_lowercase().contains("already bound") {
                return Err(err);
            }
        }
    }

    let policy_args = vec![
        "local".into(),
        "publication-policy".into(),
        opts.agent.clone(),
        "--policy".into(),
        "auto".into(),
    ];
    run_curie_child(
        &policy_args,
        &BTreeMap::new(),
        "enable automatic publication policy",
    )?;

    Ok(QuickstartOutput::Ready {
        context: LOCAL_CONTEXT.into(),
        repo: first_repo,
        intake: POLL_INTAKE.into(),
        app_id,
        mention: format!("@{}", preflight.slug),
        slug: preflight.slug,
        mention_inferred: false,
        repos: opts.repos,
        label: effective_label.clone(),
        label_inferred: opts.label.is_none(),
        runner_image: None,
        agent: opts.agent,
        trigger_label: opts.label,
        effective_label,
        deadline_seconds: opts.execution_deadline_seconds,
        budget_usd: super::quickstart_budget(
            opts.budget_usd,
            opts.model
                .as_deref()
                .unwrap_or(super::ANTHROPIC_DEFAULT_MODEL),
        ),
        output_tokens: opts
            .output_tokens
            .unwrap_or(super::DEFAULT_OUTPUT_TOKENS_PER_RUN),
        credit_remaining_usd: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_local_forges_json_produces_valid_github_app_schema() {
        let raw = build_local_forges_json(
            "123456",
            "acme-factory",
            "curie-factory",
            &[ResolvedLocalRepo {
                path: "acme-corp/acme-bot".into(),
                project_id: "987654321".into(),
            }],
        );
        let parsed: serde_json::Value = serde_json::from_str(&raw).expect("valid JSON");
        assert_eq!(parsed["code_hosts"][0]["credential"]["type"], "github_app");
        assert_eq!(parsed["code_hosts"][0]["credential"]["app_id"], "123456");
        assert_eq!(
            parsed["code_hosts"][0]["credential"]["private_key_file"],
            LOCAL_PEM_CONTAINER_PATH
        );
        assert_eq!(parsed["trackers"][0]["label"], "curie-factory");
        assert_eq!(parsed["trackers"][0]["mention"], "acme-factory");
        assert_eq!(parsed["bindings"][0]["tracker_scope_id"], "987654321");
        assert_eq!(
            parsed["bindings"][0]["repos"][0]["path"],
            "acme-corp/acme-bot"
        );
        assert_eq!(parsed["bindings"][0]["repos"][0]["project_id"], "987654321");
    }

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
