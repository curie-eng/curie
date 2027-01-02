//! The saved factory settings of a local compose stack.
//!
//! `curie factory quickstart --local` turns the factory on through the compose
//! environment, which lasts only as long as the child that sets it. The settings
//! are therefore saved beside the install's keys (`local_stack_keys`), one file
//! per compose project at `<config dir>/local/<project>.factory.json`, and
//! `local up`, `local rebuild` and `local comms` all pass them on.
//!
//! The file holds no secret. The GitHub App private key lives only in the
//! project's `curie_bundles` volume, where the API reads it, so `local down
//! --wipe` removes the key with the volume and then the file.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::exit::CliError;
use crate::local_stack_keys::{probe_volume, VolumeProbe};
use crate::ops::{plain, run_capture, OpsCommand};

/// The compose variable with the forge config. A shell that sets it configures
/// the factory itself, so nothing saved applies.
pub const FORGES_ENV: &str = "CURIE_FORGES";
const DELIVERY_BUDGET_ENV: &str = "CURIE_DELIVERY_BUDGET_S";
const RUNNER_TIMEOUT_ENV: &str = "CURIE_RUNNER_TOTAL_TIMEOUT_S";
const HOOK_LEASE_ENV: &str = "CURIE_HOOK_CLAIM_LEASE_S";
/// The shortest and the longest run the API and the worker accept.
const MIN_RUN_SECONDS: f64 = 60.0;
const MAX_RUN_SECONDS: f64 = 43_200.0;
/// The API refuses the development default. Polling takes no signed delivery.
const POLL_WEBHOOK_SECRET: &str = "local-poll-unused-secret";
const POLL_INTERVAL_S: u64 = 15;

const KEY_FILE: &str = ".curie-factory-github-app.pem";
/// Where the API container reads the GitHub App private key.
pub const KEY_CONTAINER_PATH: &str = "/var/lib/curie/bundles/.curie-factory-github-app.pem";

/// The image that writes the key into the volume: the stack's own Valkey one, so
/// nothing more is pulled. Must equal `compose.dev.yaml`.
const SEED_IMAGE: &str = "valkey/valkey:8.1.10-alpine";

/// The volume of `project` that holds the key, next to the bundles.
pub fn key_volume(project: &str) -> String {
    format!("{project}_curie_bundles")
}

/// One repository the factory serves. GitHub's numeric id survives a rename.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FactoryRepo {
    pub path: String,
    pub project_id: String,
}

/// What a local stack's factory runs on.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FactorySettings {
    /// The `CURIE_FORGES` document: one GitHub App and a binding per repository.
    pub forges: Value,
    /// How long the worker lets any one run take. Each agent's own deadline
    /// ends its runs, so this only has to be as long as the longest one
    /// quickstart set.
    pub run_ceiling_seconds: u32,
}

impl FactorySettings {
    pub fn new(
        app_id: &str,
        slug: &str,
        label: &str,
        repos: &[FactoryRepo],
        run_ceiling_seconds: u32,
    ) -> Self {
        let github = json!({
            "name": "github",
            "kind": "github",
            "host": "github.com",
            "api_url": "https://api.github.com",
            "credential": {
                "type": "github_app",
                "app_id": app_id,
                "private_key_file": KEY_CONTAINER_PATH,
            },
        });
        let mut tracker = github.clone();
        tracker["label"] = json!(label);
        tracker["mention"] = json!(slug);
        tracker["poll_interval_s"] = json!(POLL_INTERVAL_S);
        let bindings: Vec<Value> = repos
            .iter()
            .map(|repo| {
                // Two paths can read the same without their slash, and the API
                // takes short lowercase names only. The id has neither problem.
                let name = format!("github-{}", repo.project_id);
                json!({
                    "name": name,
                    "tracker": "github",
                    "tracker_scope_id": repo.project_id,
                    "repos": [{
                        "alias": name,
                        "code_host": "github",
                        "project_id": repo.project_id,
                        "path": repo.path,
                    }],
                })
            })
            .collect();
        Self {
            forges: json!({
                "code_hosts": [github],
                "trackers": [tracker],
                "bindings": bindings,
            }),
            run_ceiling_seconds,
        }
    }

    /// The settings a running API container shows, when quickstart made them.
    /// `None` for a factory somebody configured by hand.
    pub fn from_api_env(env: &BTreeMap<String, String>) -> Option<Self> {
        let forges: Value = serde_json::from_str(env.get(FORGES_ENV)?).ok()?;
        let one_github_app = |list: &str| {
            forges[list].as_array().is_some_and(|entries| {
                matches!(entries.as_slice(), [entry]
                    if entry["credential"]["private_key_file"] == KEY_CONTAINER_PATH)
            })
        };
        if !(one_github_app("code_hosts") && one_github_app("trackers")) {
            return None;
        }
        let settings = Self {
            run_ceiling_seconds: env
                .get(DELIVERY_BUDGET_ENV)
                .and_then(|value| value.parse().ok())
                .unwrap_or_default(),
            forges,
        };
        (!settings.app_id().is_empty()).then_some(settings)
    }

    pub fn app_id(&self) -> &str {
        self.forges["code_hosts"][0]["credential"]["app_id"]
            .as_str()
            .unwrap_or_default()
    }

    pub fn repos(&self) -> Vec<FactoryRepo> {
        let text = |value: &Value| value.as_str().unwrap_or_default().to_string();
        self.forges["bindings"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|binding| &binding["repos"][0])
            .map(|repo| FactoryRepo {
                path: text(&repo["path"]),
                project_id: text(&repo["project_id"]),
            })
            .collect()
    }

    /// The compose environment that runs the factory on these settings, next to
    /// what `shell` sets.
    fn compose_env(&self, shell: impl Fn(&str) -> Option<String>) -> Result<Vec<(String, String)>> {
        let paths: Vec<String> = self.repos().into_iter().map(|repo| repo.path).collect();
        let mut env = vec![
            ("FACTORY_ENABLED", "true".to_string()),
            ("FACTORY_INTAKE", "poll".into()),
            ("GITHUB_WEBHOOK_SECRET", POLL_WEBHOOK_SECRET.into()),
            ("GITHUB_REPO_ALLOWLIST", json!(paths).to_string()),
            ("GITHUB_APP_ID", self.app_id().into()),
            // A key of the shell would win over the file, for another App.
            ("GITHUB_APP_PRIVATE_KEY", String::new()),
            ("GITHUB_APP_PRIVATE_KEY_FILE", KEY_CONTAINER_PATH.into()),
            (FORGES_ENV, self.forges.to_string()),
        ];
        let limits = RunLimits::resolve(self.run_ceiling_seconds, shell)?;
        env.push((DELIVERY_BUDGET_ENV, limits.budget.to_string()));
        env.push((RUNNER_TIMEOUT_ENV, limits.request.to_string()));
        Ok(env
            .into_iter()
            .map(|(name, value)| (name.to_string(), value))
            .collect())
    }
}

/// The two limits the worker puts on every run, in seconds.
#[derive(Debug, PartialEq)]
struct RunLimits {
    /// The whole run.
    budget: f64,
    /// One request to the runner, which a factory run is.
    request: f64,
}

impl RunLimits {
    /// The factory's `ceiling`, unless the shell sets a limit itself. A limit it
    /// leaves out follows the one it sets. What the API or the worker would
    /// refuse at boot is refused here, while the stack still runs.
    fn resolve(ceiling: u32, shell: impl Fn(&str) -> Option<String>) -> Result<Self> {
        let set = |name: &str| -> Result<Option<f64>> {
            // Compose reads an empty limit as unset. It hands an empty lease on,
            // and the API refuses to start on that.
            let raw = shell(name).filter(|raw| name == HOOK_LEASE_ENV || !raw.is_empty());
            let Some(raw) = raw else {
                return Ok(None);
            };
            match raw.trim().parse::<f64>() {
                Ok(seconds) if seconds > 0.0 && seconds.is_finite() => Ok(Some(seconds)),
                _ => Err(refuse_limit(
                    format!("{name} is {raw:?} in this shell, which is not a number of seconds"),
                    format!("Unset {name}"),
                )),
            }
        };
        let ceiling = f64::from(ceiling);
        let (own_budget, own_request) = (set(DELIVERY_BUDGET_ENV)?, set(RUNNER_TIMEOUT_ENV)?);
        let budget = own_budget.unwrap_or(ceiling.max(own_request.unwrap_or(0.0)));
        let request = own_request.unwrap_or(budget);
        if request > budget {
            return Err(refuse_limit(
                format!("{RUNNER_TIMEOUT_ENV} is {request} in this shell, above {DELIVERY_BUDGET_ENV}, which is {budget}"),
                format!("Unset {RUNNER_TIMEOUT_ENV}, or raise {DELIVERY_BUDGET_ENV}"),
            ));
        }
        if !(MIN_RUN_SECONDS..=MAX_RUN_SECONDS).contains(&budget) {
            return Err(refuse_limit(
                format!("a run may take from {MIN_RUN_SECONDS} to {MAX_RUN_SECONDS} seconds, and this shell asks for {budget}"),
                format!("Change or unset {DELIVERY_BUDGET_ENV} and {RUNNER_TIMEOUT_ENV}"),
            ));
        }
        if let Some(lease) = set(HOOK_LEASE_ENV)?.filter(|lease| *lease < budget) {
            return Err(refuse_limit(
                format!("{HOOK_LEASE_ENV} is {lease} in this shell, below the {budget} seconds a run on this stack may take with its Software Factory"),
                format!("Unset {HOOK_LEASE_ENV}, or set it to {budget} or more"),
            ));
        }
        Ok(Self { budget, request })
    }
}

fn refuse_limit(problem: String, fix: String) -> anyhow::Error {
    CliError::usage(format!("{problem}. {fix}"))
        .with_fix(fix)
        .into()
}

/// Refuse a shell whose run limits would stop the stack, or end a run before
/// `deadline_seconds`, the deadline quickstart is about to report.
pub fn check_run_limits(ceiling: u32, deadline_seconds: u32) -> Result<()> {
    let limits = RunLimits::resolve(ceiling, raw_shell_value)?;
    if limits.request >= f64::from(deadline_seconds) {
        return Ok(());
    }
    let name = match shell_value(RUNNER_TIMEOUT_ENV) {
        Some(_) => RUNNER_TIMEOUT_ENV,
        None => DELIVERY_BUDGET_ENV,
    };
    Err(refuse_limit(
        format!(
            "{name} is {} in this shell, so a run would end before its deadline of {deadline_seconds} seconds",
            limits.request
        ),
        format!("Unset {name}, or pass a shorter --execution-deadline"),
    ))
}

/// `held` with each of `new` added, or replacing the entry of the same GitHub
/// repository.
pub fn merge_repos(mut held: Vec<FactoryRepo>, new: &[FactoryRepo]) -> Vec<FactoryRepo> {
    for repo in new {
        match held.iter_mut().find(|known| {
            known.project_id == repo.project_id || known.path.eq_ignore_ascii_case(&repo.path)
        }) {
            Some(known) => *known = repo.clone(),
            None => held.push(repo.clone()),
        }
    }
    held
}

/// `<config dir>/local/<project>.factory.json`. A compose project name has no
/// dot, so this never meets another project's key file.
fn settings_path(project: &str) -> Result<PathBuf> {
    let keys = crate::local_stack_keys::path_in(&crate::secrets::config_dir()?, project)?;
    Ok(keys.with_file_name(format!("{project}.factory.json")))
}

fn load_settings_from(path: &Path) -> Result<Option<FactorySettings>> {
    let raw = match std::fs::read_to_string(path) {
        Ok(raw) => raw,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => {
            return Err(error)
                .with_context(|| format!("reading local factory settings {}", path.display()))
        }
    };
    serde_json::from_str(&raw)
        .map(Some)
        .with_context(|| format!("parsing local factory settings {}", path.display()))
}

/// The saved settings of `project`, or `None` when it has no factory.
pub fn load_settings(project: &str) -> Result<Option<FactorySettings>> {
    load_settings_from(&settings_path(project)?)
}

/// Save `settings` for `project`, or remove what is saved when `None`.
pub fn save_settings(project: &str, settings: Option<&FactorySettings>) -> Result<()> {
    let path = settings_path(project)?;
    let Some(settings) = settings else {
        return match std::fs::remove_file(&path) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(error)
                .with_context(|| format!("removing local factory settings {}", path.display())),
            _ => Ok(()),
        };
    };
    let body = serde_json::to_vec_pretty(settings).context("serializing the factory settings")?;
    crate::local_stack_keys::write_private_in_dir(&path, &body)
}

fn raw_shell_value(name: &str) -> Option<String> {
    std::env::var(name).ok()
}

fn shell_value(name: &str) -> Option<String> {
    raw_shell_value(name).filter(|value| !value.is_empty())
}

/// Refuse a shell that configures the factory itself: what quickstart saves
/// would never apply.
pub fn refuse_shell_config() -> Result<()> {
    if shell_value(FORGES_ENV).is_none() {
        return Ok(());
    }
    let fix = format!("Unset {FORGES_ENV} and rerun");
    Err(CliError::usage(format!(
        "{FORGES_ENV} is set in this shell, so the local stack would use it instead of what quickstart sets up. {fix}"
    ))
    .with_fix(fix)
    .into())
}

/// Whether the API can read the App key in `project`'s volume.
async fn key_is_present(project: &str, dry_run: bool) -> Result<bool> {
    // A mount of a missing volume would create it outside compose.
    if probe_volume(&key_volume(project)).await == VolumeProbe::Absent {
        return Ok(false);
    }
    let args = key_args(project, KeyStep::Check).into_iter().map(plain);
    match run_capture(&OpsCommand::new("docker", args.collect())).await {
        Ok((true, stdout, _)) => Ok(stdout.trim() == "present"),
        // A plan is made without docker too.
        _ if dry_run => Ok(true),
        Ok((_, _, stderr)) => {
            Err(CliError::failure(format!(
                "could not check the Software Factory's GitHub App key: {}. Check that Docker is running, then rerun",
                stderr.trim()
            ))
            .with_fix("check that Docker is running, then rerun")
            .into())
        }
        Err(error) => Err(error.context("checking the Software Factory's GitHub App key")),
    }
}

/// The compose environment of `project`'s saved factory, empty without one.
/// Saved settings whose key is gone are dropped with a warning, because the API
/// refuses to start on a key it cannot read.
pub async fn saved_compose_env(project: &str, dry_run: bool) -> Result<Vec<(String, String)>> {
    if shell_value(FORGES_ENV).is_some() {
        return Ok(Vec::new());
    }
    let Some(settings) = load_settings(project)? else {
        return Ok(Vec::new());
    };
    if !key_is_present(project, dry_run).await? {
        crate::ui::ui().warn(
            "The Software Factory is off: its GitHub App key is no longer in this stack's volume. Run `curie factory quickstart --local` again to set it up.",
        );
        if !dry_run {
            save_settings(project, None)?;
        }
        return Ok(Vec::new());
    }
    settings.compose_env(raw_shell_value)
}

/// The `docker volume create` arguments for the key's volume. The labels are
/// the ones compose writes, so it adopts the volume as its own.
pub fn key_volume_args(project: &str) -> Vec<String> {
    vec![
        "volume".into(),
        "create".into(),
        "--label".into(),
        format!("com.docker.compose.project={project}"),
        "--label".into(),
        "com.docker.compose.volume=curie_bundles".into(),
        key_volume(project),
    ]
}

/// What a helper container does with the key in the volume.
#[derive(Debug, Clone, Copy)]
pub enum KeyStep {
    /// Write the key from stdin and set an earlier one aside.
    Save,
    /// Put the earlier key back, or remove the new one when there was none.
    Restore,
    /// Drop the earlier key: the new one works.
    Accept,
    /// Print `present` when the API's user can read a key.
    Check,
}

/// The `docker run` arguments of `step` on `project`'s volume, with no path of
/// this machine and no key in them. The API runs as uid 1000 and is the only
/// reader of the key. It also owns the folder: docker gives a volume the image's
/// owner only while the volume is still empty.
pub fn key_args(project: &str, step: KeyStep) -> Vec<String> {
    let key = format!("/mnt/{KEY_FILE}");
    let script = match step {
        KeyStep::Save => format!(
            "set -e; umask 077; cat >{key}.new; chown 1000:1000 /mnt {key}.new; chmod 0400 {key}.new; rm -f {key}.old; if [ -e {key} ]; then cp -p {key} {key}.old; fi; mv -f {key}.new {key}"
        ),
        KeyStep::Restore => {
            format!("if [ -e {key}.old ]; then mv -f {key}.old {key}; else rm -f {key}; fi")
        }
        KeyStep::Accept => format!("rm -f {key}.old"),
        KeyStep::Check => {
            format!("if [ -r {key} ] && [ -s {key} ]; then echo present; else echo missing; fi")
        }
    };
    let user = match step {
        KeyStep::Check => "1000:1000",
        _ => "0:0",
    };
    vec![
        "run".into(),
        "--rm".into(),
        "-i".into(),
        "--network".into(),
        "none".into(),
        "--user".into(),
        user.into(),
        "--mount".into(),
        format!("type=volume,src={},dst=/mnt", key_volume(project)),
        "--entrypoint".into(),
        "/bin/sh".into(),
        SEED_IMAGE.into(),
        "-c".into(),
        script,
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn factory_repo(path: &str, id: &str) -> FactoryRepo {
        FactoryRepo {
            path: path.into(),
            project_id: id.into(),
        }
    }

    fn sample_settings() -> FactorySettings {
        let repos = [
            factory_repo("acme-corp/one", "1"),
            factory_repo("acme-corp/two", "2"),
        ];
        FactorySettings::new("123456", "acme-factory", "curie-factory", &repos, 10_800)
    }

    #[test]
    fn the_forge_document_names_the_app_the_key_file_and_every_repository() {
        let settings = sample_settings();
        for list in ["code_hosts", "trackers"] {
            let credential = &settings.forges[list][0]["credential"];
            assert_eq!(credential["type"], "github_app");
            assert_eq!(credential["app_id"], "123456");
            assert_eq!(credential["private_key_file"], KEY_CONTAINER_PATH);
        }
        assert_eq!(settings.forges["trackers"][0]["label"], "curie-factory");
        assert_eq!(settings.forges["trackers"][0]["mention"], "acme-factory");
        assert_eq!(settings.forges["bindings"][1]["tracker_scope_id"], "2");
        assert_eq!(
            settings.repos(),
            [
                factory_repo("acme-corp/one", "1"),
                factory_repo("acme-corp/two", "2")
            ]
        );
        assert!(KEY_CONTAINER_PATH.ends_with(KEY_FILE));
    }

    #[test]
    fn a_running_api_is_read_back_only_when_quickstart_configured_it() {
        let mut env = BTreeMap::from([
            (FORGES_ENV.to_string(), sample_settings().forges.to_string()),
            (DELIVERY_BUDGET_ENV.to_string(), "10800".to_string()),
        ]);
        assert_eq!(FactorySettings::from_api_env(&env), Some(sample_settings()));
        let by_hand = sample_settings()
            .forges
            .to_string()
            .replace(KEY_CONTAINER_PATH, "/run/secrets/app.pem");
        env.insert(FORGES_ENV.into(), by_hand);
        assert_eq!(FactorySettings::from_api_env(&env), None);
    }

    #[test]
    fn the_key_is_written_the_way_the_stack_reads_it() {
        let root = concat!(env!("CARGO_MANIFEST_DIR"), "/../");
        let compose = std::fs::read_to_string(format!("{root}compose.dev.yaml")).unwrap();
        assert!(compose.contains(&format!("image: {SEED_IMAGE}\n")));
        assert!(compose.contains("- curie_bundles:/var/lib/curie/bundles\n"));
        let api = std::fs::read_to_string(format!("{root}apps/api/Dockerfile")).unwrap();
        assert!(api.contains("USER 1000\n"));
        let args = key_args("acme-dev", KeyStep::Save).join(" ");
        assert!(args.contains("src=acme-dev_curie_bundles,"), "{args}");
        assert!(args.contains("chmod 0400"), "{args}");
    }

    #[test]
    fn repositories_are_added_and_a_renamed_one_is_replaced() {
        let merged = merge_repos(
            vec![
                factory_repo("acme-corp/one", "1"),
                factory_repo("acme-corp/two", "2"),
            ],
            &[
                factory_repo("acme-corp/renamed", "2"),
                factory_repo("acme-corp/three", "3"),
            ],
        );
        assert_eq!(
            merged,
            [
                factory_repo("acme-corp/one", "1"),
                factory_repo("acme-corp/renamed", "2"),
                factory_repo("acme-corp/three", "3")
            ]
        );
    }

    #[test]
    fn a_limit_the_shell_leaves_out_follows_the_one_it_sets() {
        let limits = |vars: &[(&str, &str)]| {
            RunLimits::resolve(10_800, |name| {
                vars.iter()
                    .find(|(known, _)| *known == name)
                    .map(|(_, value)| value.to_string())
            })
            .map(|limits| (limits.budget, limits.request))
            .ok()
        };
        let (budget, request, lease) = (DELIVERY_BUDGET_ENV, RUNNER_TIMEOUT_ENV, HOOK_LEASE_ENV);
        assert_eq!(limits(&[]), Some((10_800.0, 10_800.0)));
        assert_eq!(limits(&[(budget, "7200")]), Some((7200.0, 7200.0)));
        assert_eq!(limits(&[(request, "900")]), Some((10_800.0, 900.0)));
        assert_eq!(limits(&[(request, "12000")]), Some((12_000.0, 12_000.0)));
        assert_eq!(limits(&[(budget, "600"), (request, "900")]), None);
        assert_eq!(limits(&[(budget, "50000")]), None);
        assert_eq!(limits(&[(budget, "30")]), None);
        assert_eq!(limits(&[(budget, "")]), Some((10_800.0, 10_800.0)));
        assert_eq!(limits(&[(lease, "")]), None);
        assert_eq!(limits(&[(budget, "soon")]), None);
        assert_eq!(limits(&[(lease, "900")]), None);
        assert_eq!(
            limits(&[(lease, "900"), (budget, "600")]),
            Some((600.0, 600.0))
        );
    }

    #[test]
    fn settings_saved_with_the_earlier_binding_names_still_load() {
        let mut old = sample_settings();
        old.forges["bindings"][0]["name"] = json!("acme-corp-one");
        old.forges["bindings"][0]["repos"][0]["alias"] = json!("acme-corp-one");
        assert_eq!(old.repos(), sample_settings().repos());
        let env = old.compose_env(|_| None).unwrap();
        let forges = env.iter().find(|(name, _)| name == FORGES_ENV).unwrap();
        assert!(forges.1.contains("acme-corp-one"), "{}", forges.1);
    }

    #[test]
    fn saved_settings_reload_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("local").join("curie.factory.json");
        assert_eq!(load_settings_from(&path).unwrap(), None);
        let body = serde_json::to_vec_pretty(&sample_settings()).unwrap();
        crate::local_stack_keys::write_private_in_dir(&path, &body).unwrap();
        assert_eq!(load_settings_from(&path).unwrap(), Some(sample_settings()));
    }
}
