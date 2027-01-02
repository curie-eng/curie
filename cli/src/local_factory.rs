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

/// The compose variable with the forge config. A shell that sets it configures
/// the factory itself, so nothing saved applies.
pub const FORGES_ENV: &str = "CURIE_FORGES";
const DELIVERY_BUDGET_ENV: &str = "CURIE_DELIVERY_BUDGET_S";
const RUNNER_TIMEOUT_ENV: &str = "CURIE_RUNNER_TOTAL_TIMEOUT_S";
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
                let alias = repo.path.replace('/', "-");
                json!({
                    "name": alias,
                    "tracker": "github",
                    "tracker_scope_id": repo.project_id,
                    "repos": [{
                        "alias": alias,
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

    /// The compose environment that runs the factory on these settings.
    fn compose_env(&self, shell_sets: impl Fn(&str) -> bool) -> Vec<(String, String)> {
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
        // The worker refuses a request timeout above the whole run's budget, so
        // the two are set together or left to the shell together.
        if !shell_sets(DELIVERY_BUDGET_ENV) && !shell_sets(RUNNER_TIMEOUT_ENV) {
            let seconds = self.run_ceiling_seconds.to_string();
            env.push((DELIVERY_BUDGET_ENV, seconds.clone()));
            env.push((RUNNER_TIMEOUT_ENV, seconds));
        }
        env.into_iter()
            .map(|(name, value)| (name.to_string(), value))
            .collect()
    }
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

fn shell_sets(name: &str) -> bool {
    std::env::var(name).is_ok_and(|value| !value.is_empty())
}

/// Refuse a shell that configures the factory itself: what quickstart saves
/// would never apply.
pub fn refuse_shell_config() -> Result<()> {
    if !shell_sets(FORGES_ENV) {
        return Ok(());
    }
    let fix = format!("Unset {FORGES_ENV} and rerun");
    Err(CliError::usage(format!(
        "{FORGES_ENV} is set in this shell, so the local stack would use it instead of what quickstart sets up. {fix}"
    ))
    .with_fix(fix)
    .into())
}

/// The compose environment of `project`'s saved factory, empty without one.
/// Saved settings whose volume is gone are dropped with a warning: the key went
/// with the volume, and the API refuses to start on a key it cannot read.
pub async fn saved_compose_env(project: &str, dry_run: bool) -> Result<Vec<(String, String)>> {
    if shell_sets(FORGES_ENV) {
        return Ok(Vec::new());
    }
    let Some(settings) = load_settings(project)? else {
        return Ok(Vec::new());
    };
    if probe_volume(&key_volume(project)).await == VolumeProbe::Absent {
        crate::ui::ui().warn(
            "The Software Factory is off: this stack's volumes were removed, and its GitHub App key with them. Run `curie factory quickstart --local` again to set it up.",
        );
        if !dry_run {
            save_settings(project, None)?;
        }
        return Ok(Vec::new());
    }
    Ok(settings.compose_env(shell_sets))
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

/// The `docker run` arguments that write the key from stdin into `project`'s
/// volume, with no path of this machine and no key in them. The API runs as uid
/// 1000 and is the only reader. It also owns the folder: docker gives a volume
/// the image's owner only while the volume is still empty.
pub fn key_seed_args(project: &str) -> Vec<String> {
    let script = format!(
        "set -e; umask 077; cat >/mnt/{KEY_FILE}.new; chown 1000:1000 /mnt /mnt/{KEY_FILE}.new; chmod 0400 /mnt/{KEY_FILE}.new; mv -f /mnt/{KEY_FILE}.new /mnt/{KEY_FILE}"
    );
    vec![
        "run".into(),
        "--rm".into(),
        "-i".into(),
        "--network".into(),
        "none".into(),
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
        let args = key_seed_args("acme-dev").join(" ");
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
    fn a_shell_that_sets_a_run_limit_keeps_both() {
        let names = |env: Vec<(String, String)>| -> Vec<String> {
            env.into_iter().map(|(name, _)| name).collect()
        };
        let all = names(sample_settings().compose_env(|_| false));
        assert!(all.contains(&DELIVERY_BUDGET_ENV.to_string()));
        assert!(all.contains(&RUNNER_TIMEOUT_ENV.to_string()));
        let shell = names(sample_settings().compose_env(|name| name == DELIVERY_BUDGET_ENV));
        assert!(!shell.contains(&DELIVERY_BUDGET_ENV.to_string()));
        assert!(!shell.contains(&RUNNER_TIMEOUT_ENV.to_string()));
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
