//! `curie cluster upgrade` against the recording process boundary (#2299 / #2301).
//!
//! `cluster_upgrade.rs` drives `FakeUpgradeHost`, which satisfies the lifecycle
//! contract by construction. These tests instead drive the real binary against
//! recording `helm`/`kubectl` processes, so they pin what `LiveHost` actually
//! issues and observes. They do not prove real Kubernetes concurrency. The
//! separate cluster acceptance run owns that evidence.
//!
//! Fixture shapes follow the Kubernetes workload/pod references used by
//! `cluster_convergence.rs`. `PATH` is process-global, so every child gets its
//! own `PATH` via `Command::env` and every test its own TempDir root.
//!
//! Upgrade convergence compares live containers against the requested chart.
//! Requested pins, installed pins and running images vary independently so a
//! retained manifest cannot silently substitute for the operator's target.
//! Facet controls also assert that unrelated convergence flags remain true.

use crate::support;

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::{Duration, Instant};

use serde_json::Value;
use sha2::{Digest, Sha256};
use support::{serve, MockServer, Response};

const HOLDER_ANNOTATION: &str = "curietech.ai/upgrade-holder";
const ACTION_ANNOTATION: &str = "curietech.ai/upgrade-action";
const CREATE_WINNER: &str = "00000000-0000-4000-8000-000000000701";
const PATCH_WINNER: &str = "00000000-0000-4000-8000-000000000702";
const RELEASE_WINNER: &str = "00000000-0000-4000-8000-000000000703";
const STALE_HOLDER: &str = "stale-holder";

/// The exact resource selector `convergence::workloads_command` issues. The
/// recording `kubectl` serves ONLY this string, so a narrower `deploy,sts,ds`
/// read fails outright instead of quietly satisfying a fixture.
const WORKLOADS: &str = "deployments,statefulsets,daemonsets,pods,jobs";

/// The named convergence sub-flags, excluding `exact`.
const FACETS: [&str; 7] = [
    "images",
    "generations",
    "replicas",
    "unavailable_zero",
    "hooks_healthy",
    "queues_drained",
    "manifest_matches",
];

/// One isolated recording harness holding `helm`, `kubectl`, the argv log, and
/// every captured payload.
struct Fixture(tempfile::TempDir);

impl Fixture {
    fn new(retained: Option<&str>) -> Self {
        let temp = tempfile::tempdir().unwrap();
        for name in ["helm", "kubectl"] {
            let path = temp.path().join(name);
            fs::write(&path, include_str!("data/upgrade-driver.py")).unwrap();
            fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
        }
        let retained = strip_annotation(retained.unwrap_or("{}"));
        let retained = match serde_json::from_str::<Value>(&retained) {
            Ok(Value::Object(mut values)) => {
                values
                    .entry("connectorCaller")
                    .or_insert_with(|| serde_json::json!({"existingSecret": "acme-caller-pair"}));
                serde_json::to_string(&values).unwrap()
            }
            _ => retained,
        };
        fs::write(temp.path().join("retained.json"), retained).unwrap();
        Self(temp)
    }

    fn set_retained(&self, values: &Value) {
        fs::write(
            self.0.path().join("retained.json"),
            serde_json::to_string(values).unwrap(),
        )
        .unwrap();
    }

    /// The target chart's own values, which `helm show values` prints and the
    /// recording `kubectl` renders SandboxTemplates over.
    fn set_chart_values(&self, values: &Value) {
        fs::write(
            self.0.path().join("chart-values.json"),
            serde_json::to_string(values).unwrap(),
        )
        .unwrap();
    }

    fn set_retirement_inputs(&self, inputs: &Value) {
        fs::write(
            self.0.path().join("retirement.json"),
            serde_json::to_string(inputs).unwrap(),
        )
        .unwrap();
    }

    /// Seed the complete upgrade checkpoint ConfigMap `kubectl get` returns.
    fn seed_checkpoint(&self, record: &Value) {
        self.seed_config_map(&checkpoint_config_map("41", None, Some(record)));
    }

    fn seed_config_map(&self, config_map: &Value) {
        fs::write(
            self.0.path().join("checkpoint.json"),
            serde_json::to_string(config_map).unwrap(),
        )
        .unwrap();
    }

    fn checkpoint(self, record: &Value) -> Self {
        self.seed_checkpoint(record);
        self
    }

    fn config_map(self, config_map: &Value) -> Self {
        self.seed_config_map(config_map);
        self
    }

    fn run(&self, scenario: &str, to: &str, chart: &str) -> Output {
        self.run_with(scenario, to, chart, &[])
    }

    /// `run`, plus any extra flags (`--dry-run`) after the fixed argument set.
    fn run_with(&self, scenario: &str, to: &str, chart: &str, extra: &[&str]) -> Output {
        self.run_with_env(scenario, to, chart, extra, &[])
    }

    /// `run_with`, plus env vars that must reach the `curie` binary.
    fn run_with_env(
        &self,
        scenario: &str,
        to: &str,
        chart: &str,
        extra: &[&str],
        extra_env: &[(&str, &str)],
    ) -> Output {
        let mut command = Command::new(env!("CARGO_BIN_EXE_curie"));
        command
            .args([
                "--json",
                "cluster",
                "upgrade",
                "--to",
                to,
                "--namespace",
                "ns",
                "--release",
                "rel",
                "--chart",
                chart,
                "--yes",
            ])
            .args(extra)
            .current_dir(
                std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                    .parent()
                    .unwrap(),
            )
            .env(
                "PATH",
                crate::support::executable::isolated_fixture_path(self.0.path()),
            )
            .env("KUBECONFIG", self.0.path().join("kubeconfig"))
            .env("UPGRADE_DRIVER_ROOT", self.0.path())
            .env("UPGRADE_DRIVER_SCENARIO", scenario);
        for (key, value) in extra_env {
            command.env(key, value);
        }
        command.output().unwrap()
    }

    /// Drive the public command with no `--chart`, from a caller-selected cwd.
    ///
    /// `release_channel` uses the debug-only channel switch to make the
    /// resolver branch durable regression coverage. It does not stand in for
    /// the separate build-stamped, checkout-free release-binary acceptance run.
    fn run_without_chart_with(
        &self,
        scenario: &str,
        to: &str,
        current_dir: &Path,
        release_channel: bool,
        extra: &[&str],
        extra_env: &[(&str, &str)],
    ) -> Output {
        let mut command = Command::new(env!("CARGO_BIN_EXE_curie"));
        command
            .args([
                "--color=never",
                "--json",
                "cluster",
                "upgrade",
                "--to",
                to,
                "--namespace",
                "ns",
                "--release",
                "rel",
                "--yes",
            ])
            .args(extra)
            .current_dir(current_dir)
            .env(
                "PATH",
                crate::support::executable::isolated_fixture_path(self.0.path()),
            )
            .env("KUBECONFIG", self.0.path().join("kubeconfig"))
            .env("UPGRADE_DRIVER_ROOT", self.0.path())
            .env("UPGRADE_DRIVER_SCENARIO", scenario)
            .env("XDG_CACHE_HOME", self.cache_home())
            .envs(extra_env.iter().copied());
        if release_channel {
            command.env("CURIE_TEST_ARTIFACT_CHANNEL", "release");
        } else {
            command.env_remove("CURIE_TEST_ARTIFACT_CHANNEL");
        }
        command.output().unwrap()
    }

    /// Drive an explicit `--chart` in either artifact channel with an isolated,
    /// initially absent cache. This is the override-precedence control for the
    /// no-flag resolver tests above.
    fn run_override_in_channel(
        &self,
        scenario: &str,
        to: &str,
        chart: &str,
        release_channel: bool,
    ) -> Output {
        let mut command = Command::new(env!("CARGO_BIN_EXE_curie"));
        command
            .args([
                "--color=never",
                "--json",
                "cluster",
                "upgrade",
                "--to",
                to,
                "--namespace",
                "ns",
                "--release",
                "rel",
                "--chart",
                chart,
                "--yes",
            ])
            .current_dir(self.0.path())
            .env(
                "PATH",
                crate::support::executable::isolated_fixture_path(self.0.path()),
            )
            .env("KUBECONFIG", self.0.path().join("kubeconfig"))
            .env("UPGRADE_DRIVER_ROOT", self.0.path())
            .env("UPGRADE_DRIVER_SCENARIO", scenario)
            .env("XDG_CACHE_HOME", self.cache_home());
        if release_channel {
            command.env("CURIE_TEST_ARTIFACT_CHANNEL", "release");
        } else {
            command.env_remove("CURIE_TEST_ARTIFACT_CHANNEL");
        }
        command.output().unwrap()
    }

    fn cache_home(&self) -> PathBuf {
        self.0.path().join("cache")
    }

    fn target_chart_cache(&self, to: &str) -> PathBuf {
        self.cache_home()
            .join("curie")
            .join(format!("v{to}"))
            .join(format!("curie-{to}.tgz"))
    }

    /// Make the recording Helm process behave like real Helm for one explicit
    /// local archive that is absent. The delegate still records the attempted
    /// consumer command before the wrapper returns Helm's refusal.
    fn reject_missing_chart(&self) -> PathBuf {
        let helm = self.0.path().join("helm");
        let recorder_dir = self.0.path().join("recorder");
        fs::create_dir(&recorder_dir).unwrap();
        let recorder = recorder_dir.join("helm");
        fs::rename(&helm, &recorder).unwrap();
        fs::write(
            &helm,
            r#"#!/bin/sh
for arg in "$@"; do
  if [ "$arg" = "$UPGRADE_DRIVER_ROOT/missing-curie.tgz" ]; then
    "$UPGRADE_DRIVER_ROOT/recorder/helm" "$@" >/dev/null 2>&1
    echo "Error: chart $arg not found" >&2
    exit 1
  fi
done
exec "$UPGRADE_DRIVER_ROOT/recorder/helm" "$@"
"#,
        )
        .unwrap();
        fs::set_permissions(&helm, fs::Permissions::from_mode(0o755)).unwrap();
        self.0.path().join("missing-curie.tgz")
    }

    fn local(&self, scenario: &str) -> Output {
        self.run(scenario, "0.9.0", "charts/curie")
    }

    fn local_human(&self, scenario: &str) -> Output {
        Command::new(env!("CARGO_BIN_EXE_curie"))
            .args([
                "--color=never",
                "cluster",
                "upgrade",
                "--to",
                "0.9.0",
                "--namespace",
                "ns",
                "--release",
                "rel",
                "--chart",
                "charts/curie",
                "--yes",
            ])
            .current_dir(
                std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                    .parent()
                    .unwrap(),
            )
            .env(
                "PATH",
                crate::support::executable::isolated_fixture_path(self.0.path()),
            )
            .env("KUBECONFIG", self.0.path().join("kubeconfig"))
            .env("UPGRADE_DRIVER_ROOT", self.0.path())
            .env("UPGRADE_DRIVER_SCENARIO", scenario)
            .output()
            .unwrap()
    }

    fn local_env(&self, scenario: &str, extra_env: &[(&str, &str)]) -> Output {
        self.run_with_env(scenario, "0.9.0", "charts/curie", &[], extra_env)
    }

    /// Every recorded invocation, in order.
    fn argv(&self) -> Vec<Vec<String>> {
        let log = self.0.path().join("argv.log");
        match fs::read_to_string(log) {
            Ok(text) => text
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect(),
            Err(_) => Vec::new(),
        }
    }

    fn issued(&self, prefix: &[&str]) -> bool {
        self.argv()
            .iter()
            .any(|call| call.len() >= prefix.len() && call[..prefix.len()] == *prefix)
    }

    /// The `helm upgrade` invocations. Empty means nothing was mutated.
    fn helm_upgrades(&self) -> Vec<Vec<String>> {
        self.argv()
            .into_iter()
            .filter(|call| {
                call.first().map(String::as_str) == Some("helm")
                    && call.get(1).map(String::as_str) == Some("upgrade")
            })
            .collect()
    }

    /// The chart operand from every Helm command that consumes the target
    /// chart: local metadata inspection, schema metadata render, and Apply.
    fn consumed_charts(&self) -> Vec<String> {
        self.argv()
            .into_iter()
            .filter_map(|call| {
                if call.first().map(String::as_str) != Some("helm") {
                    return None;
                }
                match call.get(1).map(String::as_str) {
                    Some("show") if call.get(2).map(String::as_str) == Some("chart") => {
                        call.get(3).cloned()
                    }
                    Some("template" | "upgrade") => call.get(3).cloned(),
                    _ => None,
                }
            })
            .collect()
    }

    /// The n-th values document (1-based) helm was handed via `-f`.
    fn values(&self, index: usize) -> String {
        fs::read_to_string(self.0.path().join(format!("values-{index}.yaml")))
            .unwrap_or_else(|error| panic!("values-{index}.yaml: {error}"))
    }

    fn captured_paths(&self, prefix: &str) -> Vec<std::path::PathBuf> {
        let prefix = format!("{prefix}-");
        let mut paths: Vec<_> = fs::read_dir(self.0.path())
            .unwrap()
            .filter_map(|entry| {
                let path = entry.unwrap().path();
                let name = path.file_name()?.to_string_lossy().into_owned();
                name.starts_with(&prefix).then_some(path)
            })
            .collect();
        paths.sort_by_key(|path| {
            path.file_stem()
                .and_then(|stem| {
                    stem.to_string_lossy()
                        .rsplit('-')
                        .next()?
                        .parse::<u32>()
                        .ok()
                })
                .unwrap_or(0)
        });
        paths
    }

    fn persisted_payloads(&self) -> String {
        let mut all = String::new();
        for path in self.captured_paths("patch") {
            all.push_str(&fs::read_to_string(&path).unwrap());
        }
        all
    }

    fn patches(&self) -> Vec<Value> {
        self.captured_paths("patch")
            .iter()
            .map(|path| serde_json::from_str(&fs::read_to_string(path).unwrap()).unwrap())
            .collect()
    }

    fn created(&self) -> Vec<Value> {
        self.captured_paths("created")
            .iter()
            .map(|path| serde_json::from_str(&fs::read_to_string(path).unwrap()).unwrap())
            .collect()
    }

    /// Every persisted `UpgradeRecord`, parsed from the sole JSON Patch path.
    fn records(&self) -> Vec<Value> {
        self.patches()
            .iter()
            .flat_map(|patch| patch.as_array().into_iter().flatten())
            .filter_map(|operation| match operation["path"].as_str()? {
                "/data" => operation.pointer("/value/record")?.as_str(),
                "/data/record" => operation["value"].as_str(),
                _ => None,
            })
            .filter_map(|record| serde_json::from_str(record).ok())
            .collect()
    }

    fn last_record(&self) -> Value {
        self.records()
            .pop()
            .unwrap_or_else(|| panic!("no checkpoint record was ever persisted"))
    }

    fn config_map_state(&self) -> Value {
        serde_json::from_str(
            &fs::read_to_string(self.0.path().join("checkpoint.json"))
                .expect("checkpoint ConfigMap state"),
        )
        .expect("checkpoint ConfigMap JSON")
    }

    fn sentinel_record(&self) -> String {
        fs::read_to_string(self.0.path().join("sentinel-record.txt"))
            .expect("external sentinel record")
    }

    fn acquired_holder(&self) -> String {
        for created in self.created() {
            if let Some(holder) = created
                .pointer("/metadata/annotations/curietech.ai~1upgrade-holder")
                .and_then(Value::as_str)
            {
                return holder.to_string();
            }
        }
        for patch in self.patches() {
            for operation in patch.as_array().into_iter().flatten() {
                if operation["op"] != "add" && operation["op"] != "replace" {
                    continue;
                }
                if operation["path"] == "/metadata/annotations" {
                    if let Some(holder) = operation
                        .pointer("/value/curietech.ai~1upgrade-holder")
                        .and_then(Value::as_str)
                    {
                        return holder.to_string();
                    }
                }
                if operation["path"] == "/metadata/annotations/curietech.ai~1upgrade-holder" {
                    return operation["value"]
                        .as_str()
                        .expect("holder value")
                        .to_string();
                }
            }
        }
        panic!("no ownership acquisition was captured")
    }

    fn acquired_action(&self) -> String {
        for created in self.created() {
            if let Some(action) = created
                .pointer("/metadata/annotations/curietech.ai~1upgrade-action")
                .and_then(Value::as_str)
            {
                return action.to_string();
            }
        }
        for patch in self.patches() {
            for operation in patch.as_array().into_iter().flatten() {
                if operation["op"] != "add" && operation["op"] != "replace" {
                    continue;
                }
                if operation["path"] == "/metadata/annotations" {
                    if let Some(action) = operation
                        .pointer("/value/curietech.ai~1upgrade-action")
                        .and_then(Value::as_str)
                    {
                        return action.to_string();
                    }
                }
                if operation["path"] == "/metadata/annotations/curietech.ai~1upgrade-action" {
                    return operation["value"]
                        .as_str()
                        .expect("action value")
                        .to_string();
                }
            }
        }
        panic!("no ownership action was captured")
    }
}

/// Drop the `_fixture` block the committed overlays carry.
///
/// It is harness annotation -- provenance prose naming the released chart and
/// the migration class under test -- not Helm values, and `config_migrate.rs`
/// removes it the same way before migrating. A real release never retains it,
/// so feeding it to the fake `helm get values` would put prose (including the
/// very env-var names these tests assert are gone) into the `-f` payload and
/// make whole-file assertions lie in both directions.
fn strip_annotation(retained: &str) -> String {
    match serde_json::from_str::<Value>(retained) {
        Ok(Value::Object(mut map)) => {
            map.remove("_fixture");
            serde_json::to_string(&Value::Object(map)).unwrap()
        }
        _ => retained.to_owned(),
    }
}

/// The `-f` document helm was handed, parsed. Helm values are YAML, and JSON is
/// YAML, so this reads whichever the migration emits. Structural assertions
/// beat substring ones here: `extraEnv` promotion has to be judged on the list
/// itself, not on whether a name appears anywhere in the file.
fn values_doc(raw: &str) -> Value {
    serde_norway::from_str(raw).unwrap_or_else(|error| panic!("values payload ({error}): {raw}"))
}

/// Every `name` across all four `extraEnv` lists the migration walks.
fn extra_env_names(values: &Value) -> Vec<String> {
    ["worker", "api", "dispatcher"]
        .iter()
        .map(|owner| format!("/{owner}/extraEnv"))
        .chain(std::iter::once("/agentSandbox/runner/extraEnv".to_string()))
        .filter_map(|pointer| values.pointer(&pointer)?.as_array())
        .flatten()
        .filter_map(|entry| entry.get("name")?.as_str().map(ToOwned::to_owned))
        .collect()
}

fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

fn visible(output: &Output) -> String {
    format!("{}{}", stdout(output), stderr(output))
}

fn json(output: &Output) -> Value {
    serde_json::from_slice(&output.stdout).unwrap_or_else(|error| {
        panic!(
            "invalid JSON ({error}): {} / {}",
            stdout(output),
            stderr(output)
        )
    })
}

/// Assert that exactly the named convergence facets are false. The "every
/// other flag is still true" half is what stops a binding that simply mirrors
/// `issues.is_empty()` onto all seven from passing a single-facet fixture.
fn only_false(json: &Value, expected_false: &[&str]) {
    let conv = &json["convergence"];
    assert!(
        conv.is_object(),
        "no convergence payload was reported: {json}"
    );
    for facet in FACETS {
        let want = !expected_false.contains(&facet);
        assert_eq!(
            conv[facet],
            Value::Bool(want),
            "convergence.{facet} must be {want}; only {expected_false:?} may be false: {json}"
        );
    }
    assert_eq!(conv["exact"], false, "{json}");
}

/// Assert the observer -- not the old `kubectl get deploy,sts,ds` stub --
/// produced this convergence payload.
fn observed_for_real(fixture: &Fixture) {
    assert!(
        fixture.issued(&["helm", "template"]),
        "The requested chart must be rendered: {:?}",
        fixture.argv()
    );
    assert!(
        fixture.issued(&["kubectl", "get", WORKLOADS]),
        "convergence must read the full workload/pod/job set, not `deploy,sts,ds`: {:?}",
        fixture.argv()
    );
}

const V084: &str = include_str!("data/upgrade-config/v0.8.4-user-values.json");
const V085: &str = include_str!("data/upgrade-config/v0.8.5-user-values.json");

/// The inline Slack credential carried by the v0.8.4 fixture. Split so the
/// literal never appears contiguously in source: a repository secret scanner
/// matches `xox[baprs]-` plus ten characters on any added line, and this file
/// asserts on the value precisely because it must never be emitted.
const SLACK_TOKEN: &str = concat!("xoxb", "-test-token-must-not-leak");

/// A checkpoint record whose durable phases are already complete through Apply.
fn applied_checkpoint(drain_completed: bool) -> Value {
    checkpoint_through(
        &[
            "plan",
            "validate",
            "drain_preflight",
            "checkpoint",
            "migrate",
            "apply",
        ],
        drain_completed,
    )
}

fn checkpoint_through(completed: &[&str], drain_completed: bool) -> Value {
    serde_json::json!({
        "target_version": "0.9.0",
        "from_version": "0.8.6",
        "known_good_version": "0.8.6",
        "completed": completed,
        "status": "in_progress",
        "plan": ["upgrade to 0.9.0"],
        "drain_completed": drain_completed,
        "convergence": null,
        "canary": null,
        "fail_forward": null,
        "resumed": false,
    })
}

fn assert_only_consumed_chart(fixture: &Fixture, expected: &str, context: &str) {
    let charts = fixture.consumed_charts();
    assert!(
        !charts.is_empty(),
        "{context}: fixture must observe at least one chart-consuming Helm command: {:?}",
        fixture.argv()
    );
    assert!(
        charts.iter().all(|chart| chart == expected),
        "{context}: every chart-consuming Helm command must use {expected}: {:?}",
        fixture.argv()
    );
}

/// #2593 -- compiled-CLI fixture proof for the release resolver branch. The
/// target archive is deliberately preseeded because this recording fixture is
/// offline; the build-stamped release-binary run remains separate acceptance
/// evidence. Running outside the checkout ensures the old literal fallback
/// cannot accidentally resolve to a real local chart. The target must differ
/// from the running CLI version so this test can distinguish target keyed cache
/// resolution from CLI version keyed resolution.
#[test]
fn release_channel_default_uses_target_chart_cache_outside_checkout() {
    const TO: &str = "0.8.9";

    assert_ne!(
        TO,
        env!("CARGO_PKG_VERSION"),
        "the target must differ from the running CLI version"
    );
    let fixture = Fixture::new(None);
    let target = fixture.target_chart_cache(TO);
    fs::create_dir_all(target.parent().unwrap()).unwrap();
    fs::write(
        &target,
        "offline fixture archive; Helm is recorded, not executed\n",
    )
    .unwrap();

    let output =
        fixture.run_without_chart_with("release-cache-prior", TO, fixture.0.path(), true, &[], &[]);
    assert!(
        output.status.success(),
        "preseeded target archive must complete the recording fixture: {} / {}",
        stdout(&output),
        stderr(&output)
    );
    let target = target.to_string_lossy().into_owned();
    assert_only_consumed_chart(&fixture, &target, "release default");

    let argv = fixture.argv();
    let schema = argv
        .iter()
        .position(|call| is_schema_compat_template(call))
        .unwrap_or_else(|| panic!("schema compatibility must render the resolved chart: {argv:?}"));
    let apply = argv
        .iter()
        .position(|call| {
            call.first().map(String::as_str) == Some("helm")
                && call.get(1).map(String::as_str) == Some("upgrade")
        })
        .unwrap_or_else(|| panic!("one Helm upgrade must be recorded: {argv:?}"));
    assert!(
        schema < apply,
        "schema compatibility must be evaluated before mutation: {argv:?}"
    );
    assert_eq!(
        fixture.helm_upgrades().len(),
        1,
        "the cached target must be applied exactly once: {argv:?}"
    );

    let cli_version_cache = fixture
        .cache_home()
        .join("curie")
        .join(format!("v{}", env!("CARGO_PKG_VERSION")))
        .join(format!("curie-{}.tgz", env!("CARGO_PKG_VERSION")))
        .to_string_lossy()
        .into_owned();
    assert!(
        !argv.iter().flatten().any(|arg| arg == &cli_version_cache),
        "upgrade resolution must key the cache by --to, not CLI version: {argv:?}"
    );
    assert!(
        !argv.iter().flatten().any(|arg| arg == "charts/curie"),
        "a release-channel default outside a checkout must not use the dev chart: {argv:?}"
    );
}

/// #2593 -- the dev-channel positive control keeps the checkout-local default,
/// including the #2588 schema render before the single Apply.
#[test]
fn dev_channel_default_uses_local_chart_from_checkout() {
    let fixture = Fixture::new(None);
    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let output =
        fixture.run_without_chart_with("schema-compatible", "0.9.0", repo_root, false, &[], &[]);
    assert!(
        output.status.success(),
        "dev default must complete from the source checkout: {} / {}",
        stdout(&output),
        stderr(&output)
    );
    assert_only_consumed_chart(&fixture, "charts/curie", "dev default");
    assert!(
        fixture
            .argv()
            .iter()
            .any(|call| is_schema_compat_template(call)),
        "schema compatibility must still render the local target chart: {:?}",
        fixture.argv()
    );
    assert_eq!(fixture.helm_upgrades().len(), 1, "{:?}", fixture.argv());
    assert!(
        !fixture.cache_home().exists(),
        "the dev local default must not consult or create the release cache"
    );
}

/// #2593 -- a dev binary invoked outside a checkout has no implicit chart to
/// validate or apply. It must refuse with the resolver's actionable remedy
/// before reaching either recording process.
#[test]
fn dev_channel_without_local_default_refuses_before_helm() {
    let fixture = Fixture::new(None);
    let output = fixture.run_without_chart_with(
        "schema-compatible",
        "0.9.0",
        fixture.0.path(),
        false,
        &[],
        &[],
    );
    assert!(
        !output.status.success(),
        "dev without charts/curie must refuse: {} / {}",
        stdout(&output),
        stderr(&output)
    );
    let message = visible(&output);
    assert!(
        message.contains("dev build")
            && message.contains("charts/curie")
            && message.contains("--chart"),
        "refusal must name the missing default and explicit remedy: {message}"
    );
    assert!(
        fixture.argv().is_empty(),
        "resolution must refuse before any Helm/Kubectl call: {:?}",
        fixture.argv()
    );
}

/// #2593 -- an explicit local archive is authoritative in both channels. The
/// release-channel loop is fixture-only branch coverage, and the absent cache
/// proves the override did not fall through to target artifact resolution.
#[test]
fn explicit_local_chart_wins_in_both_channels_without_cache() {
    for release_channel in [false, true] {
        let fixture = Fixture::new(None);
        let chart = fixture.0.path().join("explicit-curie.tgz");
        fs::write(
            &chart,
            "offline fixture archive; Helm is recorded, not executed\n",
        )
        .unwrap();
        let chart = chart.to_string_lossy().into_owned();
        let output =
            fixture.run_override_in_channel("schema-compatible", "0.9.0", &chart, release_channel);
        let channel = if release_channel { "release" } else { "dev" };
        assert!(
            output.status.success(),
            "explicit local chart must complete in {channel}: {} / {}",
            stdout(&output),
            stderr(&output)
        );
        assert_only_consumed_chart(&fixture, &chart, channel);
        assert!(
            !fixture.cache_home().exists(),
            "explicit {channel} override must not consult or create the target cache"
        );
    }
}

/// #2593 / #2594 -- an explicit Helm-resolved ref also wins in both channels,
/// stays uncached, and carries `--version <to>` through target schema render
/// and Apply.
#[test]
fn explicit_chart_ref_wins_in_both_channels_without_cache() {
    const CHART: &str = "oci://example.invalid/curie";
    for release_channel in [false, true] {
        let fixture = Fixture::new(None);
        let output =
            fixture.run_override_in_channel("schema-compatible", "0.9.0", CHART, release_channel);
        let channel = if release_channel { "release" } else { "dev" };
        assert!(
            output.status.success(),
            "explicit chart ref must complete in {channel}: {} / {}",
            stdout(&output),
            stderr(&output)
        );
        assert_only_consumed_chart(&fixture, CHART, channel);

        let chart_calls: Vec<_> = fixture
            .argv()
            .into_iter()
            .filter(|call| {
                is_schema_compat_template(call)
                    || (call.first().map(String::as_str) == Some("helm")
                        && call.get(1).map(String::as_str) == Some("upgrade"))
            })
            .collect();
        assert_eq!(
            chart_calls.len(),
            2,
            "{channel} must render schema metadata and Apply: {:?}",
            fixture.argv()
        );
        for call in chart_calls {
            assert!(
                call.windows(2)
                    .any(|pair| pair[0] == "--version" && pair[1] == "0.9.0"),
                "{channel} must pin the explicit ref to --to: {call:?}"
            );
        }
        assert!(
            !fixture.cache_home().exists(),
            "explicit {channel} ref must not consult or create the target cache"
        );
    }
}

/// #2593 -- a cold release-channel dry-run is network-free and cannot inspect
/// the absent target archive yet. It must say those target checks are pending,
/// while still running the independent retained-configuration migration.
#[test]
fn release_channel_dry_run_plans_target_cache_and_url_without_fetching() {
    let fixture = Fixture::new(Some(V084));
    let target = fixture.target_chart_cache("0.9.0");
    let url = "https://github.com/curie-eng/curie/releases/download/v0.9.0/curie-0.9.0.tgz";
    let output = fixture.run_without_chart_with(
        "schema-compatible",
        "0.9.0",
        fixture.0.path(),
        true,
        &["--dry-run"],
        &[],
    );
    assert!(
        output.status.success(),
        "release dry-run must plan without downloading: {} / {}",
        stdout(&output),
        stderr(&output)
    );
    let target = target.to_string_lossy().into_owned();
    let output_text = visible(&output);
    assert!(
        output_text.contains(url) && output_text.contains(&target),
        "dry-run must report the target release URL and cache path: {output_text}"
    );
    assert!(
        !fixture.cache_home().exists(),
        "dry-run must not create the cache or fetch the target archive"
    );
    let plan = json(&output)["plan"].as_array().unwrap().clone();
    let helm_line = plan
        .iter()
        .filter_map(Value::as_str)
        .find(|line| line.starts_with("helm upgrade "))
        .unwrap_or_else(|| panic!("cold dry-run has no Helm plan line: {plan:?}"));
    assert_eq!(
        helm_line,
        format!("helm upgrade rel {target} -n ns --wait --timeout 15m -f <retained-values>"),
        "the downloaded archive is a local chart at Apply, so the cold plan must omit --version"
    );
    assert!(
        plan.iter()
            .filter_map(Value::as_str)
            .any(|line| line.contains("pending")
                && line.contains("chart metadata")
                && line.contains("schema compatibility")),
        "cold dry-run must name the unavailable target checks as pending: {plan:?}"
    );
    assert!(
        plan.iter()
            .filter_map(Value::as_str)
            .any(|line| line.contains("config schema: 0.8.6 -> 0.9.0")),
        "cold dry-run must still migrate retained configuration: {plan:?}"
    );
    assert_eq!(
        fixture
            .argv()
            .iter()
            .filter(|call| call.len() >= 3
                && call[..3] == ["helm", "get", "values"]
                && !call.iter().any(|arg| arg == "--all"))
            .count(),
        1,
        "retained configuration must still be read exactly once: {:?}",
        fixture.argv()
    );
    assert!(
        fixture.consumed_charts().is_empty(),
        "an absent archive cannot be inspected or rendered during a network-free dry-run: {:?}",
        fixture.argv()
    );
    assert!(
        fixture.helm_upgrades().is_empty(),
        "dry-run must not mutate: {:?}",
        fixture.argv()
    );
}

#[test]
fn cold_release_stock_layer_dry_run_defers_target_runner() {
    let registry = stock_registry(true);
    let fixture = stock_fixture();
    let retained = fs::read(fixture.0.path().join("retained.json")).unwrap();
    let output = fixture.run_without_chart_with(
        "schema-compatible",
        "0.9.0",
        fixture.0.path(),
        true,
        &["--dry-run"],
        &[("CURIE_TEST_SRE_BOT_REGISTRY_ENDPOINT", &registry.base_url)],
    );
    assert_eq!(output.status.code(), Some(0), "{}", visible(&output));
    let body = json(&output);
    let conditional = plan_line(&body, "runner layers conditional rebind:");
    for fact in [
        "dark-factory",
        "0.9.0",
        "pending",
        "target runner",
        "chart download",
    ] {
        assert!(conditional.contains(fact), "{conditional}");
    }
    assert!(!conditional.contains("acme-bot"), "{conditional}");
    let owner = plan_line(&body, "runner layers:");
    assert!(owner.contains("acme-bot"), "{owner}");
    assert!(!owner.contains("dark-factory"), "{owner}");
    let text = visible(&output);
    assert!(text.contains(&retirement("acme-bot")), "{text}");
    assert!(!text.contains(&retirement("dark-factory")), "{text}");
    for forbidden in [
        "stock runner layer cannot be rebound",
        "agentSandbox.runner.digest",
        "--allow-stock-layer-clear",
        "refusal at validate",
        "runner layers rebound:",
    ] {
        assert!(!text.contains(forbidden), "{text}");
    }
    assert!(registry.recorded().is_empty(), "{:?}", registry.recorded());
    assert!(!fixture.cache_home().exists());
    assert!(fixture.consumed_charts().is_empty(), "{:?}", fixture.argv());
    assert!(!fixture.issued(&["helm", "show", "values"]));
    assert!(!fixture.issued(&["helm", "pull"]));
    assert!(mutating_calls(&fixture).is_empty(), "{:?}", fixture.argv());
    assert_eq!(
        fs::read(fixture.0.path().join("retained.json")).unwrap(),
        retained
    );
}

/// #2593 -- a cached release archive is available during dry-run, so the
/// local metadata pin and target schema validation must both execute. Neither
/// command nor the plan may carry the Helm version flag for a local archive.
#[test]
fn release_channel_cached_dry_run_checks_target_without_version_flag() {
    let fixture = Fixture::new(Some(V084));
    let target = fixture.target_chart_cache("0.9.0");
    fs::create_dir_all(target.parent().unwrap()).unwrap();
    fs::write(
        &target,
        "offline fixture archive; Helm is recorded, not executed\n",
    )
    .unwrap();

    let output = fixture.run_without_chart_with(
        "schema-compatible",
        "0.9.0",
        fixture.0.path(),
        true,
        &["--dry-run"],
        &[],
    );
    assert!(
        output.status.success(),
        "cached release dry-run must complete its checks: {} / {}",
        stdout(&output),
        stderr(&output)
    );
    let target = target.to_string_lossy().into_owned();
    assert_only_consumed_chart(&fixture, &target, "cached release dry-run");
    let chart_calls: Vec<_> = fixture
        .argv()
        .into_iter()
        .filter(|call| {
            (call.get(1).map(String::as_str) == Some("show")
                && call.get(2).map(String::as_str) == Some("chart"))
                || is_schema_compat_template(call)
        })
        .collect();
    assert_eq!(
        chart_calls.len(),
        2,
        "cached dry-run must inspect chart metadata and render target schema metadata: {:?}",
        fixture.argv()
    );
    assert!(
        chart_calls
            .iter()
            .all(|call| !call.iter().any(|arg| arg == "--version")),
        "local archive checks must not carry a version flag Helm ignores: {chart_calls:?}"
    );
    let plan = json(&output)["plan"].as_array().unwrap().clone();
    assert!(
        !plan
            .iter()
            .filter_map(Value::as_str)
            .any(|line| line.contains("pending")),
        "available target checks must not be reported as pending: {plan:?}"
    );
    assert!(
        plan.iter().filter_map(Value::as_str).any(|line| {
            line == format!(
                "helm upgrade rel {target} -n ns --wait --timeout 2940s -f <retained-values>"
            ) && !line.contains("--version")
        }),
        "cached plan must use the exact local-archive command head: {plan:?}"
    );
    assert!(
        fixture.helm_upgrades().is_empty(),
        "cached dry-run must not mutate: {:?}",
        fixture.argv()
    );
}

/// #2593 -- pending target checks do not excuse an independent retained-value
/// conflict. A cold dry-run must still surface the same Validate refusal while
/// keeping chart inspection pending and the release cache absent.
#[test]
fn release_channel_cold_dry_run_still_reports_config_conflict() {
    let mut values = conflict_values("999");
    values["agentSandbox"] = serde_json::json!({"runnerImages": {"dark-factory": STOCK_OLD}});
    let fixture = Fixture::new(Some(&values.to_string()));
    let output = fixture.run_without_chart_with(
        "schema-compatible",
        "0.9.0",
        fixture.0.path(),
        true,
        &["--dry-run"],
        &[],
    );
    assert!(
        !output.status.success(),
        "a refusing dry-run reports the refusal in its plan and fails (#2862): {} / {}",
        stdout(&output),
        stderr(&output)
    );
    let plan = json(&output)["plan"].to_string();
    assert!(
        plan.contains("refusal at validate")
            && plan.contains("CURIE_RUNNER_TOTAL_TIMEOUT_S")
            && plan.contains("worker.runnerTotalTimeoutSeconds"),
        "cold dry-run must preserve the retained-configuration refusal: {plan}"
    );
    assert!(
        plan.contains("pending")
            && plan.contains("chart metadata")
            && plan.contains("schema compatibility"),
        "the unrelated target checks must remain explicitly pending: {plan}"
    );
    assert!(
        fixture.issued(&["helm", "get", "values"]),
        "the conflict must come from the real retained-values consumer: {:?}",
        fixture.argv()
    );
    assert!(
        fixture.consumed_charts().is_empty(),
        "cold target checks must not execute against an absent archive: {:?}",
        fixture.argv()
    );
    assert!(!fixture.cache_home().exists());
    assert!(fixture.helm_upgrades().is_empty());
    assert!(mutating_calls(&fixture).is_empty(), "{:?}", fixture.argv());
    assert!(!visible(&output).contains("--allow-stock-layer-clear"));
}

/// #2593 -- an explicit operand never inherits the release resolver's pending
/// download state. Real Helm refuses this absent local archive during target
/// schema rendering, and that refusal must remain visible before mutation.
#[test]
fn explicit_missing_chart_refuses_without_becoming_pending_release_download() {
    let fixture = Fixture::new(None);
    let missing = fixture.reject_missing_chart();
    let missing = missing.to_string_lossy().into_owned();
    let output = fixture.run_with("schema-compatible", "0.9.0", &missing, &["--dry-run"]);
    assert!(
        !output.status.success(),
        "dry-run refusal belongs in the plan and fails the dry run (#2862)"
    );
    let plan = json(&output)["plan"].to_string();
    assert!(
        plan.contains("refusal at validate")
            && plan.contains("could not render target schema compatibility metadata")
            && plan.contains(&missing),
        "the target consumer's missing-chart refusal must reach the plan: {plan}"
    );
    assert!(
        !plan.contains("pending"),
        "an explicit operand must never masquerade as a pending release asset: {plan}"
    );
    assert!(
        !fixture.cache_home().exists(),
        "an explicit operand must not consult or populate release cache"
    );
    assert!(
        fixture.helm_upgrades().is_empty(),
        "missing explicit chart must refuse before mutation: {:?}",
        fixture.argv()
    );
}

fn checkpoint_config_map(
    resource_version: &str,
    annotations: Option<Value>,
    record: Option<&Value>,
) -> Value {
    let mut metadata = serde_json::json!({
        "name": "rel-upgrade-checkpoint",
        "namespace": "ns",
        "resourceVersion": resource_version,
        "labels": {
            "app.kubernetes.io/managed-by": "curie",
            "curietech.ai/upgrade": "checkpoint",
        },
    });
    if let Some(annotations) = annotations {
        metadata["annotations"] = annotations;
    }
    let mut config_map = serde_json::json!({
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": metadata,
    });
    if let Some(record) = record {
        config_map["data"] = serde_json::json!({
            "record": serde_json::to_string(record).unwrap(),
        });
    }
    config_map
}

fn is_checkpoint_get(call: &[String]) -> bool {
    call.len() >= 3
        && call[0] == "kubectl"
        && call[1] == "get"
        && call[2] == "configmap"
        && call.iter().any(|arg| arg == "rel-upgrade-checkpoint")
}

fn argv_starts(call: &[String], prefix: &[&str]) -> bool {
    call.len() >= prefix.len()
        && call
            .iter()
            .zip(prefix)
            .all(|(actual, expected)| actual == expected)
}

fn is_checkpoint_patch(call: &[String]) -> bool {
    call.len() >= 3
        && call[0] == "kubectl"
        && call[1] == "patch"
        && call[2] == "configmap"
        && call.iter().any(|arg| arg == "rel-upgrade-checkpoint")
}

fn patch_has(patch: &Value, operation: &str, path: &str) -> bool {
    patch.as_array().is_some_and(|operations| {
        operations
            .iter()
            .any(|item| item["op"] == operation && item["path"] == path)
    })
}

fn is_record_patch(patch: &Value) -> bool {
    patch_has(patch, "add", "/data")
        || patch_has(patch, "add", "/data/record")
        || patch_has(patch, "replace", "/data/record")
}

fn is_release_patch(patch: &Value) -> bool {
    patch_has(
        patch,
        "remove",
        "/metadata/annotations/curietech.ai~1upgrade-holder",
    )
}

// T1(a) -- #2301 "requires no direct Helm command or merge-flag choice", as
// amended by driver Ruling 2: a local chart path is never pinned with
// `--version` (Helm silently ignores it there).
#[test]
fn local_chart_upgrade_does_not_pass_a_version_flag() {
    let fixture = Fixture::new(None);
    let output = fixture.local("healthy");
    let upgrades = fixture.helm_upgrades();
    assert_eq!(
        upgrades.len(),
        1,
        "one mutation expected: {:?} / {}",
        fixture.argv(),
        stderr(&output)
    );
    assert!(
        !upgrades[0].iter().any(|arg| arg == "--version"),
        "a local chart path must not carry a --version pin Helm ignores: {:?}",
        upgrades[0]
    );
}

/// Helm keeps release status and chart metadata on separate command surfaces.
/// The v3.16.4 sources are:
/// https://github.com/helm/helm/blob/v3.16.4/cmd/helm/status.go
/// https://github.com/helm/helm/blob/v3.16.4/cmd/helm/get_metadata.go
/// A prior runtime observation returned metadata with string version `0.9.0`,
/// numeric revision `2`, chart `acme-upgrade`, and appVersion `0.9.0`.
#[test]
fn installed_chart_version_comes_from_helm_metadata() {
    let fixture = Fixture::new(None);
    let output = fixture.local("healthy");
    assert!(
        output.status.success(),
        "the real metadata shape must complete the upgrade: {:?} / {}",
        fixture.argv(),
        visible(&output)
    );
    let reads: Vec<_> = fixture
        .argv()
        .into_iter()
        .filter(|call| call.len() >= 3 && call[..3] == ["helm", "get", "metadata"])
        .collect();
    assert!(!reads.is_empty(), "chart metadata was never read");
    assert!(
        reads.iter().all(|call| {
            call.iter()
                .map(String::as_str)
                .take(6)
                .eq(["helm", "get", "metadata", "rel", "-n", "ns"])
                && call
                    .windows(2)
                    .any(|pair| pair == ["--revision", "1"] || pair == ["--revision", "2"])
                && call.windows(2).any(|pair| pair == ["-o", "json"])
        }),
        "chart version reads must select the serving Helm revision: {reads:?}"
    );
    let history: Vec<_> = fixture
        .argv()
        .into_iter()
        .filter(|call| argv_starts(call, &["helm", "history"]))
        .collect();
    assert!(!history.is_empty(), "serving history was never read");
    assert!(
        history.iter().all(|call| call
            .iter()
            .map(String::as_str)
            .eq(["helm", "history", "rel", "-n", "ns", "-o", "json", "--max", "256",])),
        "history must use the complete release history command: {history:?}"
    );
    let result = json(&output);
    assert_eq!(result["from_version"], "0.8.6", "{result}");
    assert_eq!(result["known_good_version"], "0.9.0", "{result}");
}

/// Helm metadata's top-level chart version is a string. A numeric value cannot
/// become the installed chart version.
#[test]
fn numeric_metadata_version_is_not_accepted_as_the_chart_version() {
    let fixture = Fixture::new(None);
    let output = fixture.local("numeric-metadata-version");
    assert!(
        fixture.issued(&["helm", "get", "metadata"]),
        "the version decision must read Helm metadata: {:?}",
        fixture.argv()
    );
    assert_eq!(
        fixture.helm_upgrades().len(),
        1,
        "Apply must run before the postcondition rejects numeric metadata: {:?}",
        fixture.argv()
    );
    assert!(
        !output.status.success(),
        "a numeric metadata version must not satisfy target 0.9.0: {}",
        stdout(&output)
    );
    assert!(
        visible(&output).contains("release reports no version"),
        "numeric metadata must preserve the absent version behavior: {}",
        visible(&output)
    );
    let records = fixture.records();
    assert!(
        !records.is_empty(),
        "the run must persist pre Apply phases before the postcondition fails"
    );
    for record in records {
        assert_ne!(
            record["known_good_version"], "0.9.0",
            "known good must not advance from numeric metadata: {record}"
        );
        assert!(
            !record["completed"]
                .as_array()
                .is_some_and(|done| done.iter().any(|phase| phase == "commit")),
            "Commit must not run after numeric metadata was rejected: {record}"
        );
    }
}

/// Kubernetes documents ConfigMap metadata and optional data here:
/// https://kubernetes.io/docs/reference/kubernetes-api/config-and-storage-resources/config-map-v1/
/// Kubernetes documents resourceVersion conflict detection here:
/// https://kubernetes.io/docs/reference/using-api/api-concepts/#resource-versions
/// The recording server omits empty annotations and data just as the observed
/// Kubernetes API did. Real race acceptance remains in the cluster run.
#[test]
fn ownership_create_precedes_every_upgrade_snapshot_and_has_server_state() {
    let fixture = Fixture::new(None);
    let output = fixture.local("healthy");
    assert!(
        output.status.success(),
        "healthy create path must complete: {:?} / {}",
        fixture.argv(),
        visible(&output)
    );

    let argv = fixture.argv();
    assert!(
        is_checkpoint_get(&argv[0]),
        "ownership read must be first: {argv:?}"
    );
    assert!(
        argv[0].windows(2).any(|pair| pair == ["-o", "json"])
            && !argv[0].iter().any(|arg| arg.contains("jsonpath")),
        "acquisition must read the complete ConfigMap object: {:?}",
        argv[0]
    );
    let first_snapshot = argv
        .iter()
        .position(|call| {
            argv_starts(call, &["helm", "history"])
                || argv_starts(call, &["helm", "get", "metadata"])
                || argv_starts(call, &["helm", "get", "values"])
                || argv_starts(call, &["helm", "show", "chart"])
                || argv_starts(call, &["helm", "template"])
                || (call.first().map(String::as_str) == Some("kubectl")
                    && call.iter().any(|arg| arg == "exec"))
        })
        .expect("upgrade snapshot command");
    let create_position = argv
        .iter()
        .position(|call| argv_starts(call, &["kubectl", "create"]))
        .expect("ownership create");
    assert!(
        create_position < first_snapshot,
        "the server must return ownership before any metadata, values, or schema snapshot: {argv:?}"
    );

    let created = fixture.created();
    assert_eq!(created.len(), 1, "one create payload expected: {argv:?}");
    let annotations = created[0]["metadata"]["annotations"]
        .as_object()
        .expect("ownership annotations");
    assert_eq!(
        annotations.len(),
        2,
        "create must carry only ownership annotations"
    );
    assert!(annotations.contains_key(HOLDER_ANNOTATION));
    assert!(
        annotations[ACTION_ANNOTATION]
            .as_str()
            .is_some_and(|action| action.contains("0.9.0")),
        "the redacted action must name the requested target: {annotations:?}"
    );
    assert!(
        created[0].get("data").is_none(),
        "the API can omit empty data, so acquisition must not invent it: {}",
        created[0]
    );
    assert_eq!(
        created[0]["metadata"]["labels"],
        serde_json::json!({
            "app.kubernetes.io/managed-by": "curie",
            "curietech.ai/upgrade": "checkpoint",
        }),
        "the created owner must retain the checkpoint labels"
    );
    assert!(
        created[0].pointer("/metadata/resourceVersion").is_none(),
        "resourceVersion must come from the server response: {}",
        created[0]
    );
    assert!(
        argv[create_position]
            .windows(2)
            .any(|pair| pair == ["-o", "json"]),
        "create must request the complete server object: {:?}",
        argv[create_position]
    );
    assert!(
        fixture
            .helm_upgrades()
            .iter()
            .all(|call| !call.iter().any(|arg| arg == "--create-namespace")),
        "ownership cannot be established in a namespace Helm creates later: {argv:?}"
    );
    assert!(
        !argv
            .iter()
            .any(|call| argv_starts(call, &["kubectl", "apply"])),
        "checkpoint writes have one JSON Patch path: {argv:?}"
    );
}

#[test]
fn existing_unowned_checkpoint_with_omitted_annotations_adds_the_complete_map() {
    let fixture = Fixture::new(None).config_map(&checkpoint_config_map("41", None, None));
    let output = fixture.local("healthy");
    assert!(output.status.success(), "{}", visible(&output));
    let holder = fixture.acquired_holder();
    let action = fixture.acquired_action();
    assert_eq!(
        fixture.patches()[0],
        serde_json::json!([
            {"op": "test", "path": "/metadata/resourceVersion", "value": "41"},
            {
                "op": "add",
                "path": "/metadata/annotations",
                "value": {
                    (HOLDER_ANNOTATION): holder,
                    (ACTION_ANNOTATION): action,
                }
            }
        ]),
        "an omitted parent map requires one complete map add"
    );
}

#[test]
fn existing_unowned_checkpoint_tests_the_full_annotation_map_before_child_adds() {
    let observed = serde_json::json!({
        "example.com/keep": "yes",
        "example.com/second": "still-here",
    });
    let fixture =
        Fixture::new(None).config_map(&checkpoint_config_map("57", Some(observed.clone()), None));
    let output = fixture.local("healthy");
    assert!(output.status.success(), "{}", visible(&output));
    let holder = fixture.acquired_holder();
    let action = fixture.acquired_action();
    assert_eq!(
        fixture.patches()[0],
        serde_json::json!([
            {"op": "test", "path": "/metadata/resourceVersion", "value": "57"},
            {"op": "test", "path": "/metadata/annotations", "value": observed},
            {
                "op": "add",
                "path": "/metadata/annotations/curietech.ai~1upgrade-holder",
                "value": holder,
            },
            {
                "op": "add",
                "path": "/metadata/annotations/curietech.ai~1upgrade-action",
                "value": action,
            },
        ]),
        "a present map requires a complete observed map test before escaped child adds"
    );
    assert_eq!(
        fixture.config_map_state()["metadata"]["annotations"],
        serde_json::json!({
            "example.com/keep": "yes",
            "example.com/second": "still-here",
        }),
        "normal release must preserve unrelated annotations"
    );
}

#[test]
fn malformed_annotations_fail_closed_before_snapshots_or_writes() {
    let fixture = Fixture::new(None).config_map(&checkpoint_config_map(
        "61",
        Some(serde_json::json!("malformed")),
        None,
    ));
    let output = fixture.local("healthy");
    assert!(
        !output.status.success(),
        "malformed annotations must refuse"
    );
    assert!(
        visible(&output).to_lowercase().contains("annotation"),
        "the malformed field must be named: {}",
        visible(&output)
    );
    assert!(
        fixture.patches().is_empty(),
        "no patch is safe: {:?}",
        fixture.argv()
    );
    assert!(
        fixture.created().is_empty(),
        "the existing object must not be recreated"
    );
    assert!(
        !fixture
            .argv()
            .iter()
            .any(|call| call.first().map(String::as_str) == Some("helm")),
        "ownership parsing must precede all Helm snapshots: {:?}",
        fixture.argv()
    );
}

#[test]
fn existing_holder_refusal_names_holder_and_action_without_helm_writes() {
    let holder = "00000000-0000-4000-8000-000000000601";
    let action = "upgrade to 0.9.0 by another current CLI";
    let fixture = Fixture::new(None).config_map(&checkpoint_config_map(
        "63",
        Some(serde_json::json!({
            (HOLDER_ANNOTATION): holder,
            (ACTION_ANNOTATION): action,
        })),
        None,
    ));
    let output = fixture.local("healthy");
    let message = visible(&output);
    assert!(!output.status.success(), "an existing holder must refuse");
    assert!(
        message.contains(holder),
        "refusal must name the holder: {message}"
    );
    assert!(
        message.contains(action),
        "refusal must name its action: {message}"
    );
    assert!(
        message.contains("wait") || message.contains("stopped"),
        "refusal must give a safe next action: {message}"
    );
    assert!(
        message.contains(&format!("--take-over {holder}")),
        "refusal must name the explicit recovery flag: {message}"
    );
    assert!(fixture.patches().is_empty(), "the loser must write nothing");
    assert!(
        fixture.created().is_empty(),
        "the loser must create nothing"
    );
    assert!(
        fixture.helm_upgrades().is_empty(),
        "the loser must not reach Helm mutation"
    );
}

fn stale_holder_fixture(record: Option<&Value>) -> Fixture {
    Fixture::new(None).config_map(&checkpoint_config_map(
        "41",
        Some(serde_json::json!({
            (HOLDER_ANNOTATION): STALE_HOLDER,
            (ACTION_ANNOTATION): "upgrade to 0.9.0 from stopped CLI",
            "acme.example/retained": "keep",
        })),
        record,
    ))
}

fn assert_ownership_released(fixture: &Fixture) {
    let state = fixture.config_map_state();
    let annotations = &state["metadata"]["annotations"];
    assert!(annotations.get(HOLDER_ANNOTATION).is_none(), "{state}");
    assert!(annotations.get(ACTION_ANNOTATION).is_none(), "{state}");
}

/// #4334: Helm history and metadata shapes follow Helm's formatters, and
/// rollback creates a fresh release revision using the selected old chart:
/// https://github.com/helm/helm/blob/v3.20.0/cmd/helm/history.go
/// https://github.com/helm/helm/blob/v3.20.0/pkg/action/get_metadata.go
/// https://github.com/helm/helm/blob/v3.20.0/pkg/action/rollback.go
/// The driver enforces JSON Patch tests as Kubernetes does, rather than
/// returning success merely because the CLI requested a takeover:
/// https://kubernetes.io/docs/reference/using-api/api-concepts/#resource-versions
#[test]
fn upgrade_take_over_recovers_a_killed_holder_and_pending_revision() {
    let durable = checkpoint_through(
        &[
            "plan",
            "validate",
            "drain_preflight",
            "checkpoint",
            "migrate",
        ],
        true,
    );
    let fixture = stale_holder_fixture(Some(&durable));
    let output = fixture.run_with(
        "pending-revision",
        "0.9.0",
        "charts/curie",
        &["--take-over", STALE_HOLDER],
    );
    assert!(
        output.status.success(),
        "{} / {:?}",
        visible(&output),
        fixture.argv()
    );
    let body = json(&output);
    assert_eq!(body["status"], "succeeded", "{body}");
    assert_eq!(body["from_version"], "0.8.6", "{body}");
    assert_eq!(body["known_good_version"], "0.9.0", "{body}");
    assert_eq!(
        body["resumed"], true,
        "the durable record must resume: {body}"
    );

    let patches = fixture.patches();
    let takeover = &patches[0];
    let operations = takeover.as_array().expect("takeover JSON Patch");
    assert_eq!(
        operations[0],
        serde_json::json!({
            "op": "test", "path": "/metadata/resourceVersion", "value": "41",
        })
    );
    assert_eq!(
        operations[1],
        serde_json::json!({
            "op": "test", "path": "/metadata/annotations/curietech.ai~1upgrade-holder",
            "value": STALE_HOLDER,
        })
    );
    assert!(patch_has(
        takeover,
        "replace",
        "/metadata/annotations/curietech.ai~1upgrade-holder"
    ));
    assert!(
        !is_record_patch(takeover),
        "takeover must preserve the durable record: {takeover}"
    );
    let holder = fixture.acquired_holder();
    assert_ne!(holder, STALE_HOLDER);
    assert_eq!(fixture.acquired_action(), "upgrade to 0.9.0");
    assert!(
        fixture.created().is_empty(),
        "takeover must preserve the ConfigMap"
    );

    let argv = fixture.argv();
    let jobs = argv
        .iter()
        .position(|call| argv_starts(call, &["kubectl", "get", "jobs"]))
        .expect("release hook Job read");
    assert!(
        argv[jobs].iter().map(String::as_str).eq([
            "kubectl",
            "get",
            "jobs",
            "-n",
            "ns",
            "-l",
            "app.kubernetes.io/instance=rel,app.kubernetes.io/managed-by=Helm",
            "-o",
            "json",
        ]),
        "takeover must use the release hook selector: {:?}",
        argv[jobs]
    );
    let acquire = argv
        .iter()
        .position(|call| is_checkpoint_patch(call))
        .unwrap();
    let rollback = argv
        .iter()
        .position(|call| argv_starts(call, &["helm", "rollback"]))
        .expect("pending orphan recovery");
    let apply = argv
        .iter()
        .position(|call| argv_starts(call, &["helm", "upgrade"]))
        .expect("resumed Helm apply");
    assert!(
        jobs < acquire && acquire < rollback && rollback < apply,
        "{argv:?}"
    );
    assert!(
        argv[rollback].iter().map(String::as_str).eq([
            "helm",
            "rollback",
            "rel",
            "4",
            "-n",
            "ns",
            "--wait",
            "--timeout",
            "15m",
        ]),
        "recovery must wait for the serving revision: {:?}",
        argv[rollback]
    );
    assert_eq!(
        argv.iter()
            .filter(|call| argv_starts(call, &["helm", "rollback"]))
            .count(),
        1
    );
    assert_eq!(fixture.helm_upgrades().len(), 1);
    assert!(
        argv.iter()
            .enumerate()
            .filter(|(_, call)| {
                argv_starts(call, &["helm", "get", "values"])
                    || argv_starts(call, &["helm", "show", "chart"])
                    || argv_starts(call, &["helm", "template"])
                    || is_alembic_current(call)
            })
            .all(|(position, _)| rollback < position),
        "rollback must precede upgrade snapshots: {argv:?}"
    );
    for (index, patch) in patches.iter().enumerate().skip(1) {
        let expected = (41 + index).to_string();
        assert!(
            patch.as_array().unwrap().iter().any(|operation| {
                operation["op"] == "test"
                    && operation["path"] == "/metadata/resourceVersion"
                    && operation["value"] == expected
            }),
            "record and release must adopt each server resourceVersion: {patch}"
        );
        assert!(
            patch.as_array().unwrap().iter().any(|operation| {
                operation["op"] == "test"
                    && operation["path"] == "/metadata/annotations/curietech.ai~1upgrade-holder"
                    && operation["value"] == holder
            }),
            "every later write must retain the new holder: {patch}"
        );
    }
    assert_ownership_released(&fixture);
    assert_eq!(
        fixture.config_map_state()["metadata"]["annotations"]["acme.example/retained"],
        "keep"
    );
}

#[test]
fn take_over_a_stopped_holder_with_no_pending_revision_resumes_and_releases_ownership() {
    let durable = checkpoint_through(
        &[
            "plan",
            "validate",
            "drain_preflight",
            "checkpoint",
            "migrate",
        ],
        true,
    );
    let fixture = stale_holder_fixture(Some(&durable));
    let output = fixture.run_with(
        "healthy",
        "0.9.0",
        "charts/curie",
        &["--take-over", STALE_HOLDER],
    );
    assert!(
        output.status.success(),
        "{} / {:?}",
        visible(&output),
        fixture.argv()
    );
    let body = json(&output);
    assert_eq!(body["status"], "succeeded", "{body}");
    assert_eq!(body["resumed"], true, "{body}");
    assert_eq!(body["from_version"], "0.8.6", "{body}");
    assert_eq!(body["known_good_version"], "0.9.0", "{body}");
    assert_eq!(fixture.helm_upgrades().len(), 1, "resume must reach Apply");
    assert!(
        !fixture.issued(&["helm", "rollback"]),
        "a deployed newest revision needs no rollback"
    );
    assert!(
        fixture.created().is_empty(),
        "the durable ConfigMap must survive takeover"
    );

    let holder = fixture.acquired_holder();
    assert_ne!(holder, STALE_HOLDER);
    let patches = fixture.patches();
    let takeovers: Vec<_> = patches
        .iter()
        .filter(|patch| {
            patch_has(
                patch,
                "replace",
                "/metadata/annotations/curietech.ai~1upgrade-holder",
            )
        })
        .collect();
    assert_eq!(
        takeovers.len(),
        1,
        "ownership must transfer once: {patches:?}"
    );
    assert_eq!(
        takeovers[0],
        &serde_json::json!([
            {"op": "test", "path": "/metadata/resourceVersion", "value": "41"},
            {"op": "test", "path": "/metadata/annotations/curietech.ai~1upgrade-holder", "value": STALE_HOLDER},
            {"op": "replace", "path": "/metadata/annotations/curietech.ai~1upgrade-holder", "value": holder},
            {"op": "add", "path": "/metadata/annotations/curietech.ai~1upgrade-action", "value": "upgrade to 0.9.0"},
        ]),
        "takeover must preserve the last durable record"
    );
    assert_eq!(patches.first(), Some(takeovers[0]));
    assert!(
        patches.iter().skip(1).any(is_record_patch),
        "resumed lifecycle must store progress"
    );
    assert!(is_release_patch(patches.last().expect("ownership release")));
    for (index, patch) in patches.iter().enumerate().skip(1) {
        let expected = (41 + index).to_string();
        assert!(
            patch.as_array().unwrap().iter().any(|operation| {
                operation["op"] == "test"
                    && operation["path"] == "/metadata/resourceVersion"
                    && operation["value"] == expected
            }),
            "later writes must chain the server resourceVersion: {patch}"
        );
        assert!(
            patch.as_array().unwrap().iter().any(|operation| {
                operation["op"] == "test"
                    && operation["path"] == "/metadata/annotations/curietech.ai~1upgrade-holder"
                    && operation["value"] == holder
            }),
            "later writes must use the new holder: {patch}"
        );
    }
    assert_ownership_released(&fixture);
    assert_eq!(
        fixture.config_map_state()["metadata"]["annotations"]["acme.example/retained"],
        "keep"
    );
}

#[test]
fn dry_run_take_over_a_stopped_holder_with_no_pending_revision_plans_no_rollback() {
    let durable = checkpoint_through(&["plan", "validate"], false);
    let fixture = stale_holder_fixture(Some(&durable));
    let before = fixture.config_map_state();
    let output = fixture.run_with(
        "healthy",
        "0.9.0",
        "charts/curie",
        &["--dry-run", "--take-over", STALE_HOLDER],
    );
    assert!(
        output.status.success(),
        "{} / {:?}",
        visible(&output),
        fixture.argv()
    );
    let body = json(&output);
    let plan = body["plan"].as_array().expect("dry takeover plan");
    assert!(
        plan.iter()
            .any(|line| line == "take over upgrade ownership from stale-holder"),
        "{body}"
    );
    assert!(
        plan.iter().any(|line| line == "phase plan: 0.8.6 -> 0.9.0"),
        "{body}"
    );
    assert!(
        plan.iter()
            .filter_map(Value::as_str)
            .any(|line| line.starts_with("helm upgrade ")),
        "{body}"
    );
    assert!(
        !plan
            .iter()
            .filter_map(Value::as_str)
            .any(|line| line.contains("helm rollback")),
        "{body}"
    );
    assert!(fixture.issued(&["helm", "history"]));
    assert!(fixture.issued(&["kubectl", "get", "jobs"]));
    assert!(mutating_calls(&fixture).is_empty(), "{:?}", fixture.argv());
    assert_eq!(fixture.config_map_state(), before);
}

#[test]
fn take_over_wrong_holder_refuses_without_a_patch() {
    for dry in [false, true] {
        let fixture = stale_holder_fixture(None);
        let before = fixture.config_map_state();
        let flags: &[&str] = if dry {
            &["--take-over", "wrong-holder", "--dry-run"]
        } else {
            &["--take-over", "wrong-holder"]
        };
        let output = fixture.run_with("pending-revision", "0.9.0", "charts/curie", flags);
        let message = visible(&output);
        assert!(!output.status.success(), "{message}");
        assert!(
            message.contains(STALE_HOLDER),
            "observed holder missing: {message}"
        );
        assert!(
            message.contains("upgrade to 0.9.0 from stopped CLI"),
            "observed action missing: {message}"
        );
        assert!(mutating_calls(&fixture).is_empty(), "{:?}", fixture.argv());
        assert_eq!(fixture.config_map_state(), before);
    }
}

/// Hook annotation and active pods are external Kubernetes/Helm fields:
/// https://helm.sh/docs/topics/charts_hooks/
/// https://kubernetes.io/docs/reference/kubernetes-api/workload-resources/job-v1/#JobStatus
#[test]
fn take_over_running_hook_refuses_before_patching() {
    for dry in [false, true] {
        let fixture = stale_holder_fixture(None);
        let flags: &[&str] = if dry {
            &["--take-over", STALE_HOLDER, "--dry-run"]
        } else {
            &["--take-over", STALE_HOLDER]
        };
        let output = fixture.run_with("take-over-running-hook", "0.9.0", "charts/curie", flags);
        let message = visible(&output);
        assert!(!output.status.success(), "{message}");
        assert!(
            message.contains("rel-upgrade-drain"),
            "running hook name missing: {message}"
        );
        assert!(fixture.issued(&["kubectl", "get", "jobs"]));
        assert!(mutating_calls(&fixture).is_empty(), "{:?}", fixture.argv());
        assert_eq!(
            fixture.config_map_state()["metadata"]["annotations"][HOLDER_ANNOTATION],
            STALE_HOLDER
        );
    }
}

#[test]
fn take_over_ignores_an_active_job_without_a_hook_annotation() {
    let fixture = stale_holder_fixture(None);
    let output = fixture.run_with(
        "take-over-active-plain-job",
        "0.9.0",
        "charts/curie",
        &["--take-over", STALE_HOLDER],
    );
    assert!(
        output.status.success(),
        "{} / {:?}",
        visible(&output),
        fixture.argv()
    );
    assert_ownership_released(&fixture);
}

#[test]
fn take_over_without_a_holder_refuses_without_creating_or_patching() {
    for existing in [false, true] {
        for dry in [false, true] {
            let fixture = Fixture::new(None);
            if existing {
                fixture.seed_checkpoint(&checkpoint_through(&["plan"], false));
            }
            let flags: &[&str] = if dry {
                &["--take-over", STALE_HOLDER, "--dry-run"]
            } else {
                &["--take-over", STALE_HOLDER]
            };
            let output = fixture.run_with("healthy", "0.9.0", "charts/curie", flags);
            let message = visible(&output);
            assert!(!output.status.success(), "{message}");
            assert!(message.contains("nothing to take over"), "{message}");
            assert!(
                message.contains("without"),
                "refusal must say to omit the flag: {message}"
            );
            assert!(mutating_calls(&fixture).is_empty(), "{:?}", fixture.argv());
        }
    }
}

#[test]
fn take_over_unreadable_hook_jobs_refuses_without_a_patch() {
    for scenario in [
        "take-over-jobs-failed",
        "take-over-jobs-malformed",
        "take-over-jobs-not-list",
    ] {
        for dry in [false, true] {
            let fixture = stale_holder_fixture(None);
            let flags: &[&str] = if dry {
                &["--take-over", STALE_HOLDER, "--dry-run"]
            } else {
                &["--take-over", STALE_HOLDER]
            };
            let output = fixture.run_with(scenario, "0.9.0", "charts/curie", flags);
            let message = visible(&output);
            assert!(!output.status.success(), "{scenario}: {message}");
            assert!(
                message.to_lowercase().contains("job"),
                "Job list refusal missing: {message}"
            );
            assert!(fixture.issued(&["kubectl", "get", "jobs"]));
            assert!(
                mutating_calls(&fixture).is_empty(),
                "{scenario}: {:?}",
                fixture.argv()
            );
            assert_eq!(
                fixture.config_map_state()["metadata"]["annotations"][HOLDER_ANNOTATION],
                STALE_HOLDER
            );
        }
    }
}

#[test]
fn take_over_cas_race_preserves_the_winner_and_never_rolls_back() {
    let fixture = stale_holder_fixture(None);
    let output = fixture.run_with(
        "take-over-cas-conflict",
        "0.9.0",
        "charts/curie",
        &["--take-over", STALE_HOLDER],
    );
    let message = visible(&output);
    assert!(!output.status.success(), "{message}");
    assert!(
        message.contains(PATCH_WINNER),
        "observed holder missing: {message}"
    );
    assert!(
        message.contains("upgrade to 0.9.0"),
        "observed action missing: {message}"
    );
    assert_eq!(fixture.patches().len(), 1, "takeover must not retry");
    assert!(fixture.created().is_empty());
    assert!(!fixture.issued(&["helm", "rollback"]));
    assert!(fixture.helm_upgrades().is_empty());
    assert_eq!(
        fixture
            .argv()
            .iter()
            .filter(|call| is_checkpoint_get(call))
            .count(),
        2,
        "one read and one conflict diagnostic: {:?}",
        fixture.argv()
    );
    let state = fixture.config_map_state();
    assert_eq!(state["metadata"]["resourceVersion"], "42");
    assert_eq!(
        state["metadata"]["annotations"][HOLDER_ANNOTATION],
        PATCH_WINNER
    );
    let record: Value = serde_json::from_str(state["data"]["record"].as_str().unwrap()).unwrap();
    assert_eq!(record["status"], "external_sentinel", "{record}");
}

#[test]
fn take_over_rollback_error_releases_ownership_and_preserves_the_record() {
    let durable = checkpoint_through(&["plan", "validate"], false);
    let fixture = stale_holder_fixture(Some(&durable));
    let output = fixture.run_with(
        "take-over-rollback-failed",
        "0.9.0",
        "charts/curie",
        &["--take-over", STALE_HOLDER],
    );
    let message = visible(&output);
    assert!(!output.status.success(), "{message}");
    assert!(message.contains("rollback failed"), "{message}");
    assert!(
        !message.contains("acme-rollback-token"),
        "rollback stderr must be redacted: {message}"
    );
    assert!(fixture.issued(&["helm", "rollback", "rel", "4"]));
    assert!(fixture.helm_upgrades().is_empty());
    assert_ownership_released(&fixture);
    let state = fixture.config_map_state();
    let record: Value = serde_json::from_str(state["data"]["record"].as_str().unwrap()).unwrap();
    assert_eq!(
        record, durable,
        "failed recovery must preserve the last durable phase"
    );
    assert_eq!(
        fixture.patches().len(),
        2,
        "takeover then release, with no record patch"
    );
    assert!(is_release_patch(&fixture.patches()[1]));
}

#[test]
fn pending_revision_without_take_over_refuses_and_releases_ownership() {
    let fixture = Fixture::new(None);
    let output = fixture.local("pending-revision");
    let message = visible(&output);
    assert!(!output.status.success(), "{message}");
    assert!(
        message.contains("revision 5") && message.contains("pending-upgrade"),
        "{message}"
    );
    assert!(
        message.contains("revision 4") && message.contains("0.8.6"),
        "{message}"
    );
    assert!(
        message.contains("helm rollback rel 4 -n ns --wait --timeout 15m"),
        "{message}"
    );
    assert!(!fixture.issued(&["helm", "rollback"]));
    assert!(fixture.helm_upgrades().is_empty());
    assert!(
        fixture.records().is_empty(),
        "pending refusal precedes durable lifecycle writes"
    );
    assert_ownership_released(&fixture);
}

#[test]
fn pending_revision_with_no_serving_revision_refuses_with_or_without_take_over() {
    for takeover in [false, true] {
        let fixture = if takeover {
            stale_holder_fixture(None)
        } else {
            Fixture::new(None)
        };
        let flags: &[&str] = if takeover {
            &["--take-over", STALE_HOLDER]
        } else {
            &[]
        };
        let output = fixture.run_with("pending-no-serving", "0.9.0", "charts/curie", flags);
        let message = visible(&output);
        assert!(!output.status.success(), "{message}");
        assert!(
            message.contains("no deployed revision") && message.contains("revision 5"),
            "{message}"
        );
        assert!(!fixture.issued(&["helm", "rollback"]));
        assert!(fixture.helm_upgrades().is_empty());
        assert_ownership_released(&fixture);
    }
}

#[test]
fn retained_values_refuse_a_nonpending_release_with_no_deployed_revision() {
    for dry in [false, true] {
        let fixture = Fixture::new(None);
        let flags: &[&str] = if dry { &["--dry-run"] } else { &[] };
        let output = fixture.run_with("failed-no-serving", "0.9.0", "charts/curie", flags);
        let message = visible(&output);
        assert!(!output.status.success(), "{message}");
        assert!(message.contains("no deployed revision"), "{message}");
        assert!(
            message.contains("revision 5") && message.contains("failed"),
            "{message}"
        );
        assert!(
            !fixture.issued(&["helm", "get", "values"]),
            "retained values must not be attributed to a nonexistent serving revision"
        );
        assert!(!fixture.issued(&["helm", "rollback"]));
        assert!(fixture.helm_upgrades().is_empty());
        if dry {
            assert!(mutating_calls(&fixture).is_empty(), "{:?}", fixture.argv());
        } else {
            assert_ownership_released(&fixture);
        }
    }
}

#[test]
fn take_over_pending_install_and_rollback_refuse_without_recovery() {
    for scenario in ["pending-install", "pending-rollback"] {
        let fixture = stale_holder_fixture(None);
        let output = fixture.run_with(
            scenario,
            "0.9.0",
            "charts/curie",
            &["--take-over", STALE_HOLDER],
        );
        let message = visible(&output);
        assert!(!output.status.success(), "{scenario}: {message}");
        assert!(
            message.contains(scenario),
            "pending status missing: {message}"
        );
        // Pin the whole sentence so swapped format arguments cannot hide
        // behind the substring checks below.
        let interrupted = if scenario == "pending-rollback" {
            "it is an interrupted rollback to revision 3; run curie cluster rollback --yes to finish it, or "
        } else {
            ""
        };
        let sentence = format!(
            "release rel newest revision 5 is {scenario}; serving revision 4 is version 0.8.6; {interrupted}run `helm rollback rel 4 -n ns --wait --timeout 15m`, then rerun cluster upgrade"
        );
        assert!(
            message.contains(&sentence),
            "refusal sentence changed: want {sentence:?} in {message}"
        );
        // #4497: a pending-rollback row records the operator's target as
        // `Rollback to <N>`, so the refusal names it and the curie command that
        // finishes it, and keeps the raw serving-revision helm command that
        // still works under CLI version skew.
        if scenario == "pending-rollback" {
            assert!(
                message.contains("interrupted rollback to revision 3"),
                "the interrupted target must be named: {message}"
            );
            assert!(
                message.contains("curie cluster rollback --yes"),
                "the finishing command must be named: {message}"
            );
            assert!(
                message.contains("helm rollback rel 4"),
                "the serving-revision helm command must stay: {message}"
            );
        } else {
            assert!(
                !message.contains("interrupted rollback"),
                "{scenario} is not a rollback: {message}"
            );
        }
        assert!(!fixture.issued(&["helm", "rollback"]));
        assert!(fixture.helm_upgrades().is_empty());
        assert_ownership_released(&fixture);
    }
}

#[test]
fn create_race_loser_reads_one_diagnostic_and_names_the_winner() {
    let fixture = Fixture::new(None);
    let output = fixture.local("acquire-create-conflict");
    let message = visible(&output);
    assert!(!output.status.success(), "the create loser must refuse");
    assert!(
        message.contains(CREATE_WINNER),
        "winner holder missing: {message}"
    );
    assert!(
        message.contains("upgrade to 0.9.0"),
        "winner action missing: {message}"
    );
    assert!(
        message.contains("wait") || message.contains("stopped"),
        "the loser needs safe recovery guidance: {message}"
    );
    assert_eq!(fixture.created().len(), 1, "create must not retry");
    assert_eq!(
        fixture
            .argv()
            .iter()
            .filter(|call| is_checkpoint_get(call))
            .count(),
        2,
        "one initial read and one diagnostic read are allowed: {:?}",
        fixture.argv()
    );
    assert!(
        fixture.patches().is_empty(),
        "the create loser must not switch to patch"
    );
    assert!(
        !fixture
            .argv()
            .iter()
            .any(|call| call.first().map(String::as_str) == Some("helm")),
        "the loser must stop before Helm snapshots: {:?}",
        fixture.argv()
    );
}

#[test]
fn patch_race_loser_reads_one_diagnostic_and_never_retries() {
    let fixture = Fixture::new(None).config_map(&checkpoint_config_map("70", None, None));
    let output = fixture.local("acquire-patch-conflict");
    let message = visible(&output);
    assert!(!output.status.success(), "the patch loser must refuse");
    assert!(
        message.contains(PATCH_WINNER),
        "winner holder missing: {message}"
    );
    assert!(
        message.contains("upgrade to 0.9.0"),
        "winner action missing: {message}"
    );
    assert!(
        message.contains("wait") || message.contains("stopped"),
        "the loser needs safe recovery guidance: {message}"
    );
    assert_eq!(
        fixture.patches().len(),
        1,
        "acquisition patch must not retry"
    );
    assert_eq!(
        fixture
            .argv()
            .iter()
            .filter(|call| is_checkpoint_get(call))
            .count(),
        2,
        "one initial read and one diagnostic read are allowed: {:?}",
        fixture.argv()
    );
    assert!(
        fixture.created().is_empty(),
        "the patch loser must not switch to create"
    );
    assert!(
        !fixture
            .argv()
            .iter()
            .any(|call| call.first().map(String::as_str) == Some("helm")),
        "the loser must stop before Helm snapshots: {:?}",
        fixture.argv()
    );
}

/// kubectl sends JSON Patch as documented here:
/// https://kubernetes.io/docs/tasks/manage-kubernetes-objects/update-api-object-kubectl-patch/
#[test]
fn record_and_release_patches_chain_server_resource_versions_and_holder() {
    let fixture = Fixture::new(None);
    let output = fixture.local("healthy");
    assert!(output.status.success(), "{}", visible(&output));
    let holder = fixture.acquired_holder();
    let patches = fixture.patches();
    assert!(
        patches.len() > 3,
        "the lifecycle must persist several phases: {patches:?}"
    );
    let argv = fixture.argv();
    let patch_calls: Vec<_> = argv
        .iter()
        .filter(|call| is_checkpoint_patch(call))
        .collect();
    assert_eq!(
        patch_calls.len(),
        patches.len(),
        "every captured patch needs one command"
    );
    assert!(
        patch_calls.iter().all(|call| {
            call.iter().any(|arg| arg == "--type=json")
                && call.iter().any(|arg| arg == "--patch-file")
                && call.windows(2).any(|pair| pair == ["-o", "json"])
        }),
        "every write must request one server returned JSON object: {patch_calls:?}"
    );

    for (index, patch) in patches.iter().enumerate() {
        let operations = patch.as_array().expect("JSON Patch array");
        assert_eq!(
            operations[0],
            serde_json::json!({
                "op": "test",
                "path": "/metadata/resourceVersion",
                "value": (100 + index).to_string(),
            }),
            "each write must use the prior server returned resourceVersion: {patch}"
        );
        assert_eq!(
            operations[1],
            serde_json::json!({
                "op": "test",
                "path": "/metadata/annotations/curietech.ai~1upgrade-holder",
                "value": holder,
            }),
            "each write must test this invocation's holder: {patch}"
        );
    }

    let record_patches: Vec<_> = patches
        .iter()
        .filter(|patch| is_record_patch(patch))
        .collect();
    assert!(!record_patches.is_empty(), "no record patch captured");
    assert_eq!(
        record_patches[0].as_array().unwrap()[2]["op"],
        "add",
        "an omitted data parent requires add"
    );
    assert_eq!(
        record_patches[0].as_array().unwrap()[2]["path"],
        "/data",
        "the record cannot be added beneath an omitted parent"
    );
    assert!(
        record_patches.iter().skip(1).all(|patch| {
            let operation = &patch.as_array().unwrap()[2];
            operation["path"] == "/data/record"
                && (operation["op"] == "add" || operation["op"] == "replace")
        }),
        "once data exists, later writes must target only data.record: {record_patches:?}"
    );

    let releases: Vec<_> = patches
        .iter()
        .filter(|patch| is_release_patch(patch))
        .collect();
    assert_eq!(releases.len(), 1, "normal completion releases exactly once");
    let release = releases[0].as_array().unwrap();
    assert_eq!(
        release.len(),
        4,
        "release is two tests and two removes: {release:?}"
    );
    assert!(release.iter().any(|operation| {
        operation["op"] == "remove"
            && operation["path"] == "/metadata/annotations/curietech.ai~1upgrade-action"
    }));
    assert!(release.iter().any(|operation| {
        operation["op"] == "remove"
            && operation["path"] == "/metadata/annotations/curietech.ai~1upgrade-holder"
    }));
    assert!(
        fixture.config_map_state()["metadata"]
            .get("annotations")
            .is_none(),
        "the API omits the empty annotations map after normal release"
    );
}

#[test]
fn stale_record_cas_preserves_the_external_sentinel_without_retry_or_reacquire() {
    let fixture = Fixture::new(None);
    let output = fixture.local("stale-record-cas");
    assert!(!output.status.success(), "stale persistence must fail");
    assert!(
        visible(&output).contains("resourceVersion") || visible(&output).contains("checkpoint"),
        "the stale checkpoint failure must surface: {}",
        visible(&output)
    );
    let patches = fixture.patches();
    assert_eq!(
        patches.len(), 2,
        "one stale record attempt and one release attempt are the complete write budget: {patches:?}"
    );
    assert_eq!(
        patches
            .iter()
            .filter(|patch| is_record_patch(patch))
            .count(),
        1,
        "a stale record write must never retry: {patches:?}"
    );
    assert_eq!(
        patches
            .iter()
            .filter(|patch| is_release_patch(patch))
            .count(),
        1,
        "ordinary error cleanup gets one CAS release attempt: {patches:?}"
    );
    assert_eq!(
        fixture.created().len(),
        1,
        "ownership must not be reacquired"
    );
    assert!(
        fixture.helm_upgrades().is_empty(),
        "stale persistence precedes Helm mutation"
    );
    assert_eq!(
        fixture.config_map_state()["data"]["record"],
        fixture.sentinel_record(),
        "the external record must remain byte identical"
    );
}

#[test]
fn release_conflict_after_success_is_nonzero_and_reports_the_observed_holder() {
    let fixture = Fixture::new(None);
    let output = fixture.local("release-conflict");
    let holder = fixture.acquired_holder();
    let message = visible(&output);
    assert!(
        !output.status.success(),
        "a failed release cannot report success"
    );
    assert_eq!(
        fixture.helm_upgrades().len(),
        1,
        "the lifecycle itself must complete"
    );
    assert!(
        message.contains("release"),
        "release failure missing: {message}"
    );
    assert!(
        message.contains(RELEASE_WINNER),
        "diagnostic must name the holder actually observed: {message}"
    );
    assert!(
        !message.contains(&format!("holder {holder} remains"))
            && !message.contains(&format!("{holder} still holds")),
        "the diagnostic must not claim the original holder remains: {message}"
    );
    assert_eq!(
        fixture.config_map_state()["metadata"]["annotations"][HOLDER_ANNOTATION],
        RELEASE_WINNER
    );
    assert_eq!(
        fixture
            .patches()
            .iter()
            .filter(|patch| is_release_patch(patch))
            .count(),
        1,
        "release must not retry"
    );
    assert_eq!(
        fixture
            .argv()
            .iter()
            .filter(|call| is_checkpoint_get(call))
            .count(),
        2,
        "release failure permits one diagnostic read"
    );
}

#[test]
fn release_failure_preserves_the_structured_lifecycle_failure() {
    let fixture = Fixture::new(None);
    let output = fixture.local("converge-then-release-conflict");
    assert!(
        !output.status.success(),
        "both failures require a nonzero exit"
    );
    let report = json(&output);
    assert_eq!(report["status"], "failed", "{report}");
    assert_eq!(report["phase"], "converge", "{report}");
    assert_eq!(report["convergence"]["images"], false, "{report}");
    assert!(report["fail_forward"].is_object(), "{report}");
    assert!(
        visible(&output).contains(RELEASE_WINNER),
        "the release diagnostic must accompany the lifecycle report: {}",
        visible(&output)
    );
}

#[test]
fn absent_namespace_guides_cluster_up_without_a_namespace_read_or_helm_write() {
    let fixture = Fixture::new(None);
    let output = fixture.local("namespace-absent");
    assert!(!output.status.success(), "an absent namespace must refuse");
    let report = json(&output);
    let error = report["error"]
        .as_str()
        .expect("namespace refusal error string");
    assert!(
        error.contains("curie cluster up"),
        "the recovery guidance must establish the install first: {error}"
    );
    assert!(
        error.contains("namespaces \"ns\" not found"),
        "the real ConfigMap GET failure must remain visible: {error}"
    );
    let argv = fixture.argv();
    assert!(
        !argv.iter().any(|call| {
            argv_starts(call, &["kubectl", "get", "namespace"])
                || argv_starts(call, &["kubectl", "get", "namespaces"])
        }),
        "ownership must not add a cluster scoped Namespace read: {argv:?}"
    );
    assert!(
        fixture.created().is_empty(),
        "a namespace NotFound from ConfigMap GET must not be mistaken for an absent object"
    );
    assert!(fixture.patches().is_empty(), "no object exists to patch");
    assert!(
        !argv
            .iter()
            .any(|call| call.first().map(String::as_str) == Some("helm")),
        "namespace refusal must precede all Helm snapshots: {argv:?}"
    );
    assert!(
        !argv.iter().flatten().any(|arg| arg == "--create-namespace"),
        "cluster upgrade must never ask Helm to create the namespace: {argv:?}"
    );
}

#[test]
fn namespace_disappearing_before_create_guides_cluster_up_without_helm_write() {
    let fixture = Fixture::new(None);
    let output = fixture.local("namespace-disappears");
    assert!(
        !output.status.success(),
        "a disappeared namespace must refuse"
    );
    let report = json(&output);
    let message = report["error"]
        .as_str()
        .expect("namespace disappearance error string");
    assert!(
        message.contains("Error from server (NotFound): error when creating \""),
        "the real create failure prefix must remain visible: {message}"
    );
    assert!(
        message.contains("curie cluster up"),
        "the recovery guidance must establish the install first: {message}"
    );
    assert!(
        message.contains("error when creating") && message.contains("namespaces \"ns\" not found"),
        "the real create failure shape must remain visible: {message}"
    );
    let argv = fixture.argv();
    assert!(
        !argv.iter().any(|call| {
            argv_starts(call, &["kubectl", "get", "namespace"])
                || argv_starts(call, &["kubectl", "get", "namespaces"])
        }),
        "ownership must not add a cluster scoped Namespace read: {argv:?}"
    );
    assert_eq!(fixture.created().len(), 1, "create must run exactly once");
    assert!(fixture.patches().is_empty(), "no object exists to patch");
    assert!(
        !argv
            .iter()
            .any(|call| call.first().map(String::as_str) == Some("helm")),
        "namespace refusal must precede all Helm snapshots: {argv:?}"
    );
}

#[test]
fn dry_run_does_not_acquire_or_mutate_cluster_ownership() {
    let fixture = Fixture::new(None);
    let output = fixture.run_with("healthy", "0.9.0", "charts/curie", &["--dry-run"]);
    assert!(output.status.success(), "{}", visible(&output));
    let argv = fixture.argv();
    assert!(
        argv.iter().any(|call| is_checkpoint_get(call)),
        "dry run must read ownership before reporting a plan: {argv:?}"
    );
    assert!(
        fixture.created().is_empty(),
        "dry run must not create ownership"
    );
    assert!(
        fixture.patches().is_empty(),
        "dry run must not patch ownership"
    );
    assert!(
        fixture.helm_upgrades().is_empty(),
        "dry run must not mutate Helm"
    );
    assert!(
        !argv
            .iter()
            .any(|call| argv_starts(call, &["kubectl", "apply"])),
        "dry run must issue no legacy checkpoint apply: {argv:?}"
    );
}

#[test]
fn dry_run_refuses_a_held_checkpoint() {
    let fixture = stale_holder_fixture(None);
    let before = fixture.config_map_state();
    let output = fixture.run_with("pending-revision", "0.9.0", "charts/curie", &["--dry-run"]);
    let message = visible(&output);
    assert!(!output.status.success(), "{message}");
    assert!(
        message.contains(STALE_HOLDER),
        "dry run must name the holder: {message}"
    );
    assert!(
        message.contains("upgrade to 0.9.0 from stopped CLI"),
        "{message}"
    );
    assert!(message.contains("--take-over stale-holder"), "{message}");
    assert!(fixture.argv().iter().any(|call| is_checkpoint_get(call)));
    assert!(mutating_calls(&fixture).is_empty(), "{:?}", fixture.argv());
    assert_eq!(fixture.config_map_state(), before);
}

#[test]
fn dry_run_reads_the_serving_revision_not_the_pending_one() {
    let fixture = stale_holder_fixture(None);
    let before = fixture.config_map_state();
    let output = fixture.run_with(
        "pending-revision",
        "0.9.0",
        "charts/curie",
        &["--dry-run", "--take-over", STALE_HOLDER],
    );
    assert!(
        output.status.success(),
        "{} / {:?}",
        visible(&output),
        fixture.argv()
    );
    let body = json(&output);
    let plan: Vec<_> = body["plan"]
        .as_array()
        .expect("dry run plan")
        .iter()
        .map(|line| line.as_str().expect("plan line"))
        .collect();
    assert!(plan.contains(&"phase plan: 0.8.6 -> 0.9.0"), "{body}");
    assert!(
        !plan
            .iter()
            .any(|line| line.contains("already installed and known-good")),
        "a pending target must not become known good: {body}"
    );
    let takeover = plan
        .iter()
        .position(|line| line.contains("take over upgrade ownership from stale-holder"))
        .expect("takeover must be planned");
    let rollback = plan
        .iter()
        .position(|line| line.contains("helm rollback rel 4 -n ns --wait --timeout 15m"))
        .expect("serving rollback must be planned");
    let upgrade = plan
        .iter()
        .position(|line| line.starts_with("helm upgrade "))
        .expect("target upgrade must still be planned");
    assert!(takeover < rollback && rollback < upgrade, "{body}");
    let reads: Vec<_> = fixture
        .argv()
        .into_iter()
        .filter(|call| argv_starts(call, &["helm", "get", "metadata"]))
        .collect();
    assert!(!reads.is_empty(), "serving metadata must be read");
    assert!(
        reads
            .iter()
            .all(|call| call.windows(2).any(|pair| pair == ["--revision", "4"])),
        "every dry-run metadata read must select serving revision 4: {reads:?}"
    );
    assert!(fixture.issued(&["helm", "history"]));
    assert!(fixture.argv().iter().any(|call| is_checkpoint_get(call)));
    assert!(mutating_calls(&fixture).is_empty(), "{:?}", fixture.argv());
    assert_eq!(fixture.config_map_state(), before);
}

/// A revision's retained values are independent of its chart version. Helm
/// reads the newest revision unless the caller explicitly supplies --revision:
/// https://github.com/helm/helm/blob/v3.20.0/pkg/action/get_values.go
/// https://github.com/helm/helm/blob/v3.20.0/pkg/action/action.go
#[test]
fn dry_run_take_over_reads_the_serving_revisions_retained_values() {
    let dry = stale_holder_fixture(None);
    let output = dry.run_with(
        "pending-divergent-values",
        "0.9.0",
        "charts/curie",
        &["--dry-run", "--take-over", STALE_HOLDER],
    );
    assert!(
        output.status.success(),
        "{} / {:?}",
        visible(&output),
        dry.argv()
    );
    let body = json(&output);
    let schema = plan_line(&body, "config schema:");
    assert_eq!(
        schema, "config schema: 0.8.6 -> 0.9.0",
        "dry takeover must migrate the serving values, not the pending target's values: {body}"
    );
    let upgrade = plan_line(&body, "helm upgrade ");
    assert!(
        upgrade.contains("-f <retained-values>"),
        "the serving overlay must be in the plan: {upgrade}"
    );
    let reads: Vec<_> = dry
        .argv()
        .into_iter()
        .filter(|call| argv_starts(call, &["helm", "get", "values"]))
        .collect();
    assert_eq!(
        reads.len(),
        1,
        "retained values must be read once: {reads:?}"
    );
    assert!(
        reads[0].windows(2).any(|pair| pair == ["--revision", "4"]),
        "dry takeover must select the serving values revision: {reads:?}"
    );

    let rendered = dry.captured_paths("render-values");
    assert!(
        !rendered.is_empty(),
        "target rendering must receive the migrated overlay"
    );
    let dry_overlay = values_doc(&fs::read_to_string(&rendered[0]).unwrap());
    assert_eq!(
        dry_overlay.pointer("/config/migratedFrom"),
        Some(&serde_json::json!("0.8.6"))
    );
    assert_eq!(
        dry_overlay.pointer("/worker/runnerTotalTimeoutSeconds"),
        Some(&serde_json::json!(120))
    );
    assert!(
        extra_env_names(&dry_overlay).contains(&"SERVING_REVISION_ONLY".to_string()),
        "{dry_overlay}"
    );
    assert!(
        !extra_env_names(&dry_overlay).contains(&"PENDING_REVISION_ONLY".to_string()),
        "{dry_overlay}"
    );
    assert!(mutating_calls(&dry).is_empty(), "{:?}", dry.argv());

    let real = stale_holder_fixture(None);
    let output = real.run_with(
        "pending-divergent-values",
        "0.9.0",
        "charts/curie",
        &["--take-over", STALE_HOLDER],
    );
    assert!(
        output.status.success(),
        "{} / {:?}",
        visible(&output),
        real.argv()
    );
    assert_eq!(real.helm_upgrades().len(), 1);
    assert_eq!(
        values_doc(&real.values(1)),
        dry_overlay,
        "the dry plan's rendered overlay must match the real takeover Apply input"
    );
    assert_ownership_released(&real);
}

#[test]
fn dry_run_pending_revision_without_take_over_refuses_without_mutation() {
    let fixture = Fixture::new(None);
    let output = fixture.run_with("pending-revision", "0.9.0", "charts/curie", &["--dry-run"]);
    let message = visible(&output);
    assert!(!output.status.success(), "{message}");
    assert!(
        message.contains("revision 5") && message.contains("pending-upgrade"),
        "{message}"
    );
    assert!(
        message.contains("revision 4") && message.contains("0.8.6"),
        "{message}"
    );
    assert!(
        message.contains("helm rollback rel 4 -n ns --wait --timeout 15m"),
        "{message}"
    );
    assert!(mutating_calls(&fixture).is_empty(), "{:?}", fixture.argv());
}

// T1(a) -- Ruling 2: the local chart's own metadata is the pin. A chart whose
// `helm show chart` version is not `--to` must refuse BEFORE any mutation.
#[test]
fn local_chart_version_mismatch_refuses_before_mutation() {
    let fixture = Fixture::new(None);
    let output = fixture.local("local-chart-mismatch");
    assert!(
        !output.status.success(),
        "a 0.8.7 chart must not satisfy --to 0.9.0: {}",
        stdout(&output)
    );
    assert!(
        fixture.helm_upgrades().is_empty(),
        "refusal must precede mutation: {:?}",
        fixture.argv()
    );
    let message = visible(&output);
    assert!(
        message.contains("0.8.7") && message.contains("0.9.0"),
        "refusal must name the chart's version and the requested version: {message}"
    );
}

// T1(b) -- #2301: a non-local ref IS resolved by Helm, so `--version <to>` must
// reach the command.
#[test]
fn remote_chart_ref_pins_the_target_version() {
    let fixture = Fixture::new(None);
    let output = fixture.run("healthy", "0.9.0", "oci://example.invalid/curie");
    let upgrades = fixture.helm_upgrades();
    assert_eq!(
        upgrades.len(),
        1,
        "one mutation expected: {:?} / {}",
        fixture.argv(),
        stderr(&output)
    );
    let position = upgrades[0]
        .iter()
        .position(|arg| arg == "--version")
        .unwrap_or_else(|| panic!("--version absent from {:?}", upgrades[0]));
    assert_eq!(
        upgrades[0].get(position + 1).map(String::as_str),
        Some("0.9.0"),
        "--version must carry the requested target: {:?}",
        upgrades[0]
    );
}

/// #2588 -- remote `helm template` for schema metadata must pin `--version`
/// the same way `helm upgrade` does, or Validate reads the latest chart.
#[test]
fn remote_chart_schema_template_pins_the_target_version() {
    let fixture = Fixture::new(None);
    let output = fixture.run("schema-compatible", "0.9.0", "oci://example.invalid/curie");
    let templates: Vec<_> = fixture
        .argv()
        .into_iter()
        .filter(|call| is_schema_compat_template(call))
        .collect();
    assert!(
        !templates.is_empty(),
        "schema Validate must render target metadata: {:?} / {}",
        fixture.argv(),
        stderr(&output)
    );
    let position = templates[0]
        .iter()
        .position(|arg| arg == "--version")
        .unwrap_or_else(|| panic!("--version absent from helm template {:?}", templates[0]));
    assert_eq!(
        templates[0].get(position + 1).map(String::as_str),
        Some("0.9.0"),
        "--version must pin helm template to the requested target: {:?}",
        templates[0]
    );
    let upgrades = fixture.helm_upgrades();
    assert_eq!(
        upgrades.len(),
        1,
        "compatible remote chart must still upgrade: {:?} / {}",
        fixture.argv(),
        stderr(&output)
    );
    let position = upgrades[0]
        .iter()
        .position(|arg| arg == "--version")
        .unwrap_or_else(|| panic!("--version absent from {:?}", upgrades[0]));
    assert_eq!(
        upgrades[0].get(position + 1).map(String::as_str),
        Some("0.9.0"),
        "--version must carry the requested target: {:?}",
        upgrades[0]
    );
}

// Helm v3.20 status removes release chart metadata and exposes its numeric
// revision as `version`, while get metadata maps the installed chart version
// to a string. These references pin the external boundary this test exercises:
// https://github.com/helm/helm/blob/v3.20.0/cmd/helm/status.go
// https://github.com/helm/helm/blob/v3.20.0/pkg/action/get_metadata.go
#[test]
fn metadata_version_drives_startup_apply_canary_and_commit() {
    let fixture = Fixture::new(None);
    let output = fixture.local("healthy");
    assert!(output.status.success(), "{}", visible(&output));
    let result = json(&output);
    assert_eq!(result["status"], "succeeded", "{result}");
    assert_eq!(result["phase"], "commit", "{result}");
    assert_eq!(result["from_version"], "0.8.6", "{result}");
    assert_eq!(result["target_version"], "0.9.0", "{result}");
    assert_eq!(result["known_good_version"], "0.9.0", "{result}");

    let calls = fixture.argv();
    let upgrade = calls
        .iter()
        .position(|call| {
            call.first().map(String::as_str) == Some("helm")
                && call.get(1).map(String::as_str) == Some("upgrade")
        })
        .expect("Apply must invoke helm upgrade");
    let workloads = calls
        .iter()
        .position(|call| {
            call.first().map(String::as_str) == Some("kubectl")
                && call.iter().any(|arg| arg == WORKLOADS)
        })
        .expect("Converge must observe workloads");
    let metadata_reads: Vec<_> = calls
        .iter()
        .enumerate()
        .filter_map(|(index, call)| {
            argv_starts(call, &["helm", "get", "metadata"]).then_some(index)
        })
        .collect();
    assert_eq!(metadata_reads.len(), 4, "source, Apply, Canary, Commit");
    assert!(metadata_reads[0] < upgrade, "source observation");
    assert!(
        upgrade < metadata_reads[1] && metadata_reads[1] < workloads,
        "Apply observation"
    );
    assert!(workloads < metadata_reads[2], "Canary observation");
    assert!(metadata_reads[2] < metadata_reads[3], "Commit observation");
    for (position, expected_revision) in metadata_reads.iter().zip(["1", "2", "2", "2"]) {
        assert!(
            calls[*position]
                .windows(2)
                .any(|pair| pair == ["--revision", expected_revision]),
            "every lifecycle observation must select its deployed revision: {:?}",
            calls[*position]
        );
        assert!(
            calls[..*position]
                .iter()
                .any(|call| argv_starts(call, &["helm", "history"])),
            "each metadata observation needs serving history: {calls:?}"
        );
    }

    assert_unusable_metadata_after_apply("stale-version", "still reports 0.8.6");
    for scenario in [
        "metadata-malformed-after",
        "metadata-missing-after",
        "metadata-numeric-after",
    ] {
        assert_unusable_metadata_after_apply(scenario, "release reports no version");
    }
}

fn assert_unusable_metadata_after_apply(scenario: &str, expected: &str) {
    let fixture = Fixture::new(None);
    let output = fixture.local(scenario);
    assert!(!output.status.success(), "{scenario} must fail");
    assert_eq!(
        fixture.helm_upgrades().len(),
        1,
        "Apply must run: {scenario}"
    );
    assert!(visible(&output).contains(expected));
    for record in fixture.records() {
        assert_ne!(record["known_good_version"], "0.9.0", "{record}");
        assert!(!record["completed"]
            .as_array()
            .is_some_and(|done| { done.iter().any(|phase| phase == "commit") }));
    }
}

// T2 -- #2301 "never reports success for an unconverged release": the observed
// chart version, not the requested string, is the authority.
//
// The fixture's `helm show chart` reports 0.9.0, so Ruling 2's pre-mutation
// refusal does NOT fire and Apply is genuinely entered -- asserted below,
// because a test that refuses at Validate proves nothing about the
// post-condition read.
#[test]
fn observed_version_divergence_fails_apply() {
    let fixture = Fixture::new(None);
    let output = fixture.local("stale-version");
    assert_eq!(
        fixture.helm_upgrades().len(),
        1,
        "Validate must pass and Apply must run, or this proves nothing: {:?} / {}",
        fixture.argv(),
        stderr(&output)
    );
    assert!(
        !output.status.success(),
        "a release still on 0.8.6 must not report success: {}",
        stdout(&output)
    );
    let message = visible(&output);
    assert!(
        message.contains("0.8.6") && message.contains("0.9.0"),
        "the failure must name the requested and the observed version: {message}"
    );
    for record in fixture.records() {
        assert_ne!(
            record["known_good_version"], "0.9.0",
            "known-good must not advance to an unobserved version: {record}"
        );
        assert!(
            !record["completed"]
                .as_array()
                .is_some_and(|done| done.iter().any(|phase| phase == "commit")),
            "Commit must not run once Apply's post-condition read failed: {record}"
        );
    }
}

// #4495: every failed phase must preserve its report while the process exits 1.
// Converge and Canary fail on observations; Commit uses the existing phase hook.
#[test]
fn failed_upgrade_exits_nonzero_in_every_phase() {
    for (scenario, phase, hook, exact) in [
        ("stale-images", "converge", None, false),
        ("canary-version-drift", "canary", None, true),
        ("healthy", "commit", Some("commit"), true),
    ] {
        let fixture = Fixture::new(None);
        let extra_env: Vec<_> = hook
            .into_iter()
            .map(|phase| ("CURIE_UPGRADE_TEST_FAIL_AT", phase))
            .collect();
        let output = fixture.local_env(scenario, &extra_env);
        assert_eq!(
            output.status.code(),
            Some(1),
            "a failed {phase} must exit 1: {}",
            visible(&output)
        );
        let report = json(&output);
        assert_eq!(report["status"], "failed", "{report}");
        assert_eq!(report["phase"], phase, "{report}");
        assert!(report["convergence"].is_object(), "{report}");
        assert_eq!(report["convergence"]["exact"], exact, "{report}");
        assert!(report["fail_forward"].is_object(), "{report}");
        assert!(
            report["fail_forward"]["command"]
                .as_str()
                .is_some_and(|command| command.starts_with("curie cluster ")),
            "{report}"
        );
        assert!(
            report["fail_forward"]["reason"]
                .as_str()
                .is_some_and(|reason| !reason.is_empty()),
            "{report}"
        );
        observed_for_real(&fixture);
        assert_eq!(fixture.helm_upgrades().len(), 1, "{phase}");
    }

    let fixture = Fixture::new(None);
    let output = fixture.local("healthy");
    assert_eq!(output.status.code(), Some(0), "{}", visible(&output));
    let report = json(&output);
    assert_eq!(report["status"], "succeeded", "{report}");
    assert_eq!(report["convergence"]["exact"], true, "{report}");
    assert_eq!(report["canary"]["passed"], true, "{report}");
}

// T3 -- #2301 "a target-version canary". Apply's own post-condition read is
// satisfied (`helm get metadata` reports 0.9.0 after the upgrade) and
// convergence is exact, THEN the release slips back to 0.8.6 before the canary.
// Only a canary that re-reads the live version can catch that; a canary that
// trusts `self.current` -- which Apply set from `--to` -- passes. This is the
// R4 tautology guard, and it deliberately does not share T2's fixture.
#[test]
fn canary_fails_when_the_observed_version_is_not_the_target() {
    let fixture = Fixture::new(None);
    let output = fixture.local("canary-version-drift");
    let json = json(&output);
    assert_eq!(
        fixture.helm_upgrades().len(),
        1,
        "Apply must have succeeded for the canary to be the phase under test: {:?}",
        fixture.argv()
    );
    for facet in FACETS {
        assert_eq!(
            json["convergence"][facet], true,
            "fixture must isolate the canary from convergence: {json}"
        );
    }
    assert_eq!(json["convergence"]["exact"], true, "{json}");
    assert_eq!(json["canary"]["passed"], false, "{json}");
    assert_eq!(json["status"], "failed", "{json}");
    assert_eq!(json["phase"], "canary", "{json}");
    assert_ne!(json["known_good_version"], "0.9.0", "{json}");
    let record = fixture.last_record();
    assert!(
        !record["completed"]
            .as_array()
            .is_some_and(|done| done.iter().any(|phase| phase == "commit")),
        "Commit must not run after a failed canary: {record}"
    );
}

// T4 -- #2301 "exact target image convergence".
//
// The release is deployed, `helm get manifest` renders the 0.9.0 images, and
// the live pods still run 0.8.6 at full ready counts with generations
// observed, hooks healthy and selectors matching. Divergence between the
// INSTALLED manifest and the live containers is the only thing `observe` can
// see -- a fixture whose manifest and pods agree reports `images: true` no
// matter how the flag is wired.
//
// `ProgressDeadlineExceeded` is stamped so the observer stops on its first
// pass instead of retrying to its 300-second deadline. It is a Rollout-facet
// issue and must not be the reason any NAMED sub-flag goes false, which is
// exactly what `only_false` pins.
#[test]
fn stale_images_fail_convergence() {
    let fixture = Fixture::new(None);
    let output = fixture.local("stale-images");
    let json = json(&output);
    observed_for_real(&fixture);
    only_false(&json, &["images"]);
    assert_eq!(json["status"], "failed", "{json}");
    assert_eq!(json["phase"], "converge", "{json}");
}

// T5 -- #2301 "healthy hooks". `helm status -o json` reports the pre-upgrade
// Job hook with `last_run.phase: Failed` AND the live Job carries a `Failed`
// condition, so `hooks_healthy` goes false because the hook state was read --
// not because `observe` errored out on a fixture that never served hooks.
//
// The hook that fails here is `rel-schema-migrate`, NOT the drain gate, and
// `only_false` asserts `queues_drained` stays true. Paired with T6 (where the
// drain gate fails and `hooks_healthy` stays true) this proves the two facets
// are genuinely distinct rather than two names for the same hook walk.
#[test]
fn failed_hook_fails_convergence() {
    let fixture = Fixture::new(None);
    let output = fixture.local("failed-hook");
    let json = json(&output);
    observed_for_real(&fixture);
    only_false(&json, &["hooks_healthy"]);
    assert_eq!(json["status"], "failed", "{json}");
    assert_eq!(json["phase"], "converge", "{json}");
}

// T6 -- #2301 "drained queues" (guards #2010), per driver Ruling 13.
//
// Ruling 7 derived this from phase bookkeeping and was withdrawn: Drain is
// always executed-or-skipped-and-pushed onto `completed` before Converge runs,
// so that predicate was always true and could not fail. The observable fact is
// the #2010 gate itself -- a Helm PRE-UPGRADE hook Job
// (`charts/curie/templates/worker-upgrade-drain.yaml`) that fires during Apply,
// which is why the Drain phase cannot see its verdict and Converge can.
//
// `queues_drained` binds to the drain Job and the attest Job by name;
// `hooks_healthy` covers every other hook. Both branches are reachable, so
// this test is a fixture and its own mutation control.
#[test]
fn failed_drain_hook_is_the_only_source_of_queues_drained() {
    // The gate refused: accepted work was still in flight when the roll began.
    let gate = Fixture::new(None);
    let output = gate.local("failed-drain-hook");
    let refused = json(&output);
    observed_for_real(&gate);
    only_false(&refused, &["queues_drained"]);
    assert_eq!(refused["status"], "failed", "{refused}");
    assert_eq!(refused["phase"], "converge", "{refused}");

    // The control: the same fixture with the drain gate succeeding. One hook
    // phase is the whole difference between these two runs.
    let drained = Fixture::new(None);
    let output = drained.local("healthy");
    let control = json(&output);
    observed_for_real(&drained);
    assert_eq!(
        control["convergence"]["queues_drained"], true,
        "a drain gate that exited 0 is a drained queue: {control}"
    );
    assert_eq!(control["convergence"]["exact"], true, "{control}");
    assert_eq!(control["status"], "succeeded", "{control}");
}

// The attest Job is the other Drain facet. A failed attest hook must refuse
// `queues_drained` the same way the drain Job does, without flipping
// `hooks_healthy`.
#[test]
fn failed_attest_hook_refuses_queues_drained() {
    let gate = Fixture::new(None);
    let output = gate.local("failed-attest-hook");
    let refused = json(&output);
    observed_for_real(&gate);
    only_false(&refused, &["queues_drained"]);
    assert_eq!(refused["status"], "failed", "{refused}");
    assert_eq!(refused["phase"], "converge", "{refused}");
}

// T6 (cont.) -- the two paths that reach Converge with the Drain PHASE
// legitimately skipped must still report drained queues. This is the
// regression the withdrawn ruling was protecting, and it survives the rebind
// because the hook, not the phase record, is now the source: a fresh install
// runs no drain hook and a same-version rerun applies no revision, so neither
// produces a Drain facet.
#[test]
fn skipped_drain_phases_still_report_drained_queues() {
    // Fresh install: no release yet, so Drain is skipped for having nothing in
    // flight (`from.is_none()`).
    let fresh = Fixture::new(None);
    let output = fresh.local("fresh-install");
    let installed = json(&output);
    assert_eq!(
        installed["convergence"]["queues_drained"], true,
        "a first install has nothing in flight and is not undrained: {installed}"
    );
    assert_eq!(installed["convergence"]["exact"], true, "{installed}");
    assert_eq!(installed["status"], "succeeded", "{installed}");
    assert_eq!(
        fresh.helm_upgrades().len(),
        1,
        "a fresh install still installs: {:?}",
        fresh.argv()
    );

    // Same-version rerun: DrainPreflight/Checkpoint/Migrate/Apply are all skipped.
    let same = Fixture::new(None);
    let output = same.local("resumed-applied");
    let rerun = json(&output);
    assert_eq!(rerun["unchanged"], true, "{rerun}");
    assert_eq!(
        rerun["convergence"]["queues_drained"], true,
        "a same-version rerun skips DrainPreflight but is not undrained: {rerun}"
    );
    assert_eq!(rerun["convergence"]["exact"], true, "{rerun}");
    assert_eq!(rerun["status"], "succeeded", "{rerun}");
    assert!(
        same.helm_upgrades().is_empty(),
        "a same-version rerun must not apply a new revision: {:?}",
        same.argv()
    );

    // A resume past Apply: #2010's exactly-once flag is not a convergence fact
    // either way, so neither setting of it may move the drained verdict.
    for drain_completed in [false, true] {
        let fixture = Fixture::new(None).checkpoint(&applied_checkpoint(drain_completed));
        let output = fixture.local("resumed-applied");
        let resumed = json(&output);
        assert_eq!(
            resumed["convergence"]["queues_drained"], true,
            "drain_completed={drain_completed} must not decide the drained facet: {resumed}"
        );
        assert_eq!(resumed["status"], "succeeded", "{resumed}");
    }
}

// T20 -- #2639: live DrainPreflight must return the worker Deployment probe,
// not a hardcoded success. A non-NotFound probe failure that stays pending
// through the phase budget fails the preflight, keeps the previous version
// serving, and never issues helm upgrade.
//
// #2830: the phase's own name and its refusal text must not claim it observed
// a drain -- it only confirmed the worker Deployment was unreachable. The
// real #2010 drain gate is the chart's pre-upgrade Helm hook Job, not this
// probe.
#[test]
fn undrained_deploy_fails_drain_preflight_before_mutation() {
    let fixture = Fixture::new(None);
    let output = fixture.local_env(
        "undrained-deploy",
        &[("CURIE_UPGRADE_DRAIN_TIMEOUT_SECS", "0")],
    );
    let json = json(&output);
    assert_eq!(json["status"], "failed", "{json}");
    assert_eq!(json["phase"], "drain_preflight", "{json}");
    assert_eq!(json["previous_serving"], true, "{json}");
    assert!(
        fixture.helm_upgrades().is_empty(),
        "DrainPreflight refusal must precede mutation: {:?}",
        fixture.argv()
    );
    assert!(
        fixture.issued(&["kubectl", "get", "deploy", "rel-worker"]),
        "DrainPreflight must probe the worker Deployment: {:?}",
        fixture.argv()
    );
    let reason = json["fail_forward"]["reason"]
        .as_str()
        .unwrap_or_else(|| panic!("no fail_forward reason: {json}"));
    assert!(
        reason.contains("reachable"),
        "fail-forward must describe the unreachable worker probe: {reason}"
    );
    assert!(
        !reason.contains("in flight"),
        "fail-forward must not claim it observed in-flight delivery work it never watched: {reason}"
    );
}

// T7 -- #2301 "compare Helm's retained target manifest with live owned objects
// before committing": a live selector that differs from the target manifest.
// The images agree here, so `manifest_matches` is the only facet that may go
// false -- a binding that maps every issue onto every flag fails this.
#[test]
fn manifest_mismatch_fails_convergence_on_the_live_path() {
    let fixture = Fixture::new(None);
    let output = fixture.local("selector-drift");
    let json = json(&output);
    observed_for_real(&fixture);
    only_false(&json, &["manifest_matches"]);
    assert_eq!(json["status"], "failed", "{json}");
    assert_eq!(json["phase"], "converge", "{json}");
}

// T8(a) -- #2301 "persist phase/checkpoint state sufficient to resume": the
// FIRST checkpoint write, before any mutation, must fail the command rather
// than being discarded by `let _ = persist_record(..)`.
#[test]
fn checkpoint_persist_failure_fails_the_command() {
    let fixture = Fixture::new(None);
    let output = fixture.local("persist-fails");
    assert!(
        !output.status.success(),
        "a lost checkpoint must not report success: {}",
        stdout(&output)
    );
    assert!(
        visible(&output).contains("checkpoint"),
        "the persist failure must surface: {}",
        visible(&output)
    );
    assert!(
        fixture.helm_upgrades().is_empty(),
        "a checkpoint lost before Apply must stop short of mutation: {:?}",
        fixture.argv()
    );
    assert_eq!(
        fixture
            .patches()
            .iter()
            .filter(|patch| is_record_patch(patch))
            .count(),
        1,
        "a non-transient checkpoint failure writes one patch document: {:?}",
        fixture.patches()
    );
    let message = visible(&output);
    assert!(
        message.contains(
            "could not persist the upgrade checkpoint: error: could not patch the checkpoint ConfigMap"
        ),
        "existing error text changed: {message}"
    );
    assert!(
        !message.contains("after 3 attempts"),
        "a non-transient failure must not be retried: {message}"
    );
}

/// #5412: one apiserver 5xx on the first record patch is retried, and the
/// upgrade still finishes with the succeeded record.
#[test]
fn transient_record_5xx_then_success_completes() {
    let fixture = Fixture::new(None);
    let output = fixture.local("record-transient-once");
    assert!(
        output.status.success(),
        "one transient checkpoint 5xx must not abort the upgrade: {}",
        visible(&output)
    );
    let body = json(&output);
    assert_eq!(body["status"], "succeeded", "{body}");
    let record = fixture.last_record();
    assert_eq!(record["status"], "succeeded", "{record}");
    assert!(
        record_completed(&record, "commit"),
        "the final record must include commit: {record}"
    );
    assert_ownership_released(&fixture);
    assert_eq!(fixture.helm_upgrades().len(), 1, "{:?}", fixture.argv());
    let record_patches: Vec<_> = fixture
        .patches()
        .into_iter()
        .filter(is_record_patch)
        .collect();
    assert!(
        !record_patches.is_empty(),
        "the refused record patch must be captured"
    );
    let first = &record_patches[0];
    assert_eq!(
        record_patches
            .iter()
            .filter(|patch| *patch == first)
            .count(),
        2,
        "the refused record patch is retried once: {record_patches:?}"
    );
    assert!(
        !visible(&output).to_ascii_lowercase().contains("conflict"),
        "a retried record write must not report a conflict: {}",
        visible(&output)
    );
}

/// #5412: a record patch that commits and still returns 5xx is adopted from
/// the reread. The copied patch document for that write stays one, and the
/// run does not report a false conflict.
#[test]
fn committed_record_5xx_is_adopted_on_read_back() {
    let fixture = Fixture::new(None);
    let output = fixture.local("record-committed-then-5xx");
    assert!(
        output.status.success(),
        "a committed record write must be adopted: {}",
        visible(&output)
    );
    let message = visible(&output);
    assert!(
        !message.to_ascii_lowercase().contains("conflict"),
        "read-back must not report a false conflict: {message}"
    );
    assert!(
        !message.contains("could not persist"),
        "read-back must not fail the checkpoint: {message}"
    );
    let record_patches: Vec<_> = fixture
        .patches()
        .into_iter()
        .filter(is_record_patch)
        .collect();
    assert!(
        !record_patches.is_empty(),
        "the committed record patch must be captured"
    );
    let first = &record_patches[0];
    assert_eq!(
        record_patches
            .iter()
            .filter(|patch| *patch == first)
            .count(),
        1,
        "exactly one patch document may carry that committed record: {record_patches:?}"
    );
    let record = fixture.last_record();
    assert_eq!(record["status"], "succeeded", "{record}");
    assert!(record_completed(&record, "commit"), "{record}");
    assert_ownership_released(&fixture);
}

/// #5412: three transient failures on one record write abort, and the error
/// names the attempt count and the last apiserver reason.
#[test]
fn transient_record_5xx_stops_after_three_attempts() {
    let fixture = Fixture::new(None);
    let output = fixture.local("record-transient-always");
    assert!(
        !output.status.success(),
        "exhausted checkpoint retries must fail: {}",
        visible(&output)
    );
    let message = visible(&output);
    assert!(
        message.contains("after 3 attempts"),
        "the error must name the attempt count: {message}"
    );
    assert!(
        message.contains("InternalError"),
        "the error must include the last transient reason: {message}"
    );
    assert_eq!(
        fixture
            .patches()
            .iter()
            .filter(|patch| is_record_patch(patch))
            .count(),
        3,
        "the write stops after three attempts: {:?}",
        fixture.patches()
    );
    assert!(
        fixture.helm_upgrades().is_empty(),
        "a lost checkpoint before Apply must stop short of mutation: {:?}",
        fixture.argv()
    );
}

/// #5412: a committed record patch whose first read-back is also transient is
/// adopted from the next read. The committed document is not patched again.
#[test]
fn transient_read_back_after_committed_record_is_adopted() {
    let fixture = Fixture::new(None);
    let output = fixture.local("record-committed-then-transient-read");
    assert!(
        output.status.success(),
        "a transient read after a committed record must not abort: {}",
        visible(&output)
    );
    let message = visible(&output);
    assert!(
        !message.to_ascii_lowercase().contains("conflict"),
        "a transient read must not become a false conflict: {message}"
    );
    assert!(
        !message.contains("could not persist"),
        "a transient read must not fail the checkpoint: {message}"
    );
    let record_patches: Vec<_> = fixture
        .patches()
        .into_iter()
        .filter(is_record_patch)
        .collect();
    assert!(
        !record_patches.is_empty(),
        "the committed record patch must be captured"
    );
    let first = &record_patches[0];
    assert_eq!(
        record_patches
            .iter()
            .filter(|patch| *patch == first)
            .count(),
        1,
        "the committed record must not be patched again: {record_patches:?}"
    );
    let record = fixture.last_record();
    assert_eq!(record["status"], "succeeded", "{record}");
    assert!(record_completed(&record, "commit"), "{record}");
    assert_ownership_released(&fixture);
}

/// #5412: acquiring a checkpoint that already holds a record adopts a
/// committed ownership patch. The patch leaves that record in place.
#[test]
fn committed_acquire_with_existing_record_is_adopted() {
    let existing = serde_json::json!({
        "target_version": "0.9.0",
        "from_version": "0.8.6",
        "known_good_version": "0.8.6",
        "completed": [],
        "status": "succeeded",
        "plan": [],
        "drain_completed": false,
        "convergence": null,
        "canary": null,
        "fail_forward": null,
        "resumed": false,
    });
    let fixture = Fixture::new(None).checkpoint(&existing);
    let output = fixture.local("acquire-committed-then-5xx");
    assert!(
        output.status.success(),
        "a committed acquire must be adopted: {}",
        visible(&output)
    );
    let message = visible(&output);
    assert!(
        !message.to_ascii_lowercase().contains("conflict"),
        "adopting an existing record must not report a conflict: {message}"
    );
    assert!(
        !message.contains("could not acquire"),
        "adopting an existing record must not fail ownership: {message}"
    );
    let acquires: Vec<_> = fixture
        .patches()
        .into_iter()
        .filter(|patch| {
            !is_record_patch(patch)
                && !is_release_patch(patch)
                && patch_has(patch, "add", "/metadata/annotations")
        })
        .collect();
    assert_eq!(
        acquires.len(),
        1,
        "the committed acquire must not be repeated: {acquires:?}"
    );
    assert_ownership_released(&fixture);
    let record = fixture.last_record();
    assert_eq!(record["status"], "succeeded", "{record}");
}

/// #5412: taking over a checkpoint that already holds a record adopts a
/// committed takeover patch instead of aborting while this run holds it.
#[test]
fn committed_takeover_with_existing_record_is_adopted() {
    let durable = checkpoint_through(
        &[
            "plan",
            "validate",
            "drain_preflight",
            "checkpoint",
            "migrate",
        ],
        true,
    );
    let fixture = stale_holder_fixture(Some(&durable));
    let output = fixture.run_with(
        "takeover-committed-then-5xx",
        "0.9.0",
        "charts/curie",
        &["--take-over", STALE_HOLDER],
    );
    assert!(
        output.status.success(),
        "a committed takeover must be adopted: {}",
        visible(&output)
    );
    let message = visible(&output);
    assert!(
        !message.to_ascii_lowercase().contains("conflict"),
        "adopting the existing record must not report a conflict: {message}"
    );
    assert!(
        !message.contains("could not take over"),
        "adopting the existing record must not fail takeover: {message}"
    );
    let takeovers: Vec<_> = fixture
        .patches()
        .into_iter()
        .filter(|patch| {
            patch_has(
                patch,
                "replace",
                "/metadata/annotations/curietech.ai~1upgrade-holder",
            )
        })
        .collect();
    assert_eq!(
        takeovers.len(),
        1,
        "the committed takeover must not be repeated: {takeovers:?}"
    );
    assert_ownership_released(&fixture);
}

#[test]
fn checkpoint_retry_late_record_commit_is_adopted_after_conflict() {
    let fixture = Fixture::new(None);
    let output = fixture.local("record-commit-after-read");
    assert!(output.status.success(), "{}", visible(&output));
    let patches: Vec<_> = fixture
        .patches()
        .into_iter()
        .filter(is_record_patch)
        .collect();
    assert_eq!(
        patches.iter().filter(|patch| *patch == &patches[0]).count(),
        2
    );
    assert_eq!(fixture.last_record()["status"], "succeeded");
    assert!(record_completed(&fixture.last_record(), "commit"));
    assert_ownership_released(&fixture);
}

#[test]
fn checkpoint_retry_late_release_commit_is_adopted_after_conflict() {
    let fixture = Fixture::new(None);
    let output = fixture.local("release-commit-after-read");
    assert!(output.status.success(), "{}", visible(&output));
    assert_eq!(
        fixture
            .patches()
            .iter()
            .filter(|patch| is_release_patch(patch))
            .count(),
        2
    );
    assert_eq!(fixture.last_record()["status"], "succeeded");
    assert_ownership_released(&fixture);
}

#[test]
fn checkpoint_retry_late_foreign_commit_stays_a_conflict() {
    let fixture = Fixture::new(None);
    let output = fixture.local("record-foreign-commit-after-read");
    let message = visible(&output);
    assert!(!output.status.success(), "{message}");
    assert!(message.contains("Conflict"), "{message}");
    assert_eq!(
        fixture
            .patches()
            .iter()
            .filter(|patch| is_record_patch(patch))
            .count(),
        2
    );
    let checkpoint: Value = serde_json::from_str(
        &fs::read_to_string(fixture.0.path().join("checkpoint.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(
        checkpoint["metadata"]["annotations"][HOLDER_ANNOTATION],
        PATCH_WINNER
    );
    let record: Value =
        serde_json::from_str(checkpoint["data"]["record"].as_str().unwrap()).unwrap();
    assert_eq!(record["status"], "external_sentinel");
    assert!(fixture.helm_upgrades().is_empty());
}

fn assert_reread_before_second_write(fixture: &Fixture, verb: &str) {
    let calls = fixture.argv();
    let writes: Vec<_> = calls
        .iter()
        .enumerate()
        .filter_map(|(index, call)| {
            (call.first().is_some_and(|part| part == "kubectl")
                && call.get(1).is_some_and(|part| part == verb))
            .then_some(index)
        })
        .collect();
    assert!(writes.len() >= 2, "{calls:?}");
    let rereads = calls[writes[0] + 1..writes[1]]
        .iter()
        .filter(|call| {
            call.len() >= 4
                && call[..4] == ["kubectl", "get", "configmap", "rel-upgrade-checkpoint"]
        })
        .count();
    assert_eq!(
        rereads, 2,
        "a failed read must be retried before another write: {calls:?}"
    );
}

#[test]
fn checkpoint_retry_record_after_transient_read_waits_for_safe_observation() {
    let fixture = Fixture::new(None);
    let output = fixture.local("record-transient-then-transient-read");
    assert!(output.status.success(), "{}", visible(&output));
    assert_reread_before_second_write(&fixture, "patch");
    let patches: Vec<_> = fixture
        .patches()
        .into_iter()
        .filter(is_record_patch)
        .collect();
    assert_eq!(
        patches.iter().filter(|patch| *patch == &patches[0]).count(),
        2
    );
    assert_eq!(fixture.last_record()["status"], "succeeded");
    assert_ownership_released(&fixture);
}

#[test]
fn checkpoint_retry_record_transient_reads_exhaust_without_second_write() {
    let fixture = Fixture::new(None);
    let output = fixture.local("record-transient-reads-exhausted");
    let message = visible(&output);
    assert!(!output.status.success(), "{message}");
    assert!(message.contains("after 3 attempts"), "{message}");
    assert!(message.contains("i/o timeout"), "{message}");
    assert_eq!(
        fixture
            .patches()
            .iter()
            .filter(|patch| is_record_patch(patch))
            .count(),
        1
    );
    assert!(fixture.helm_upgrades().is_empty());
}

#[test]
fn checkpoint_retry_last_committed_record_attempt_is_adopted() {
    let fixture = Fixture::new(None);
    let output = fixture.local("record-third-committed-then-5xx");
    assert!(output.status.success(), "{}", visible(&output));
    let patches: Vec<_> = fixture
        .patches()
        .into_iter()
        .filter(is_record_patch)
        .collect();
    assert_eq!(
        patches.iter().filter(|patch| *patch == &patches[0]).count(),
        3
    );
    assert_eq!(fixture.last_record()["status"], "succeeded");
    assert_ownership_released(&fixture);
}

#[test]
fn checkpoint_retry_committed_create_after_transient_read_is_adopted() {
    let fixture = Fixture::new(None);
    let output = fixture.local("create-committed-then-transient-read");
    assert!(output.status.success(), "{}", visible(&output));
    assert_eq!(
        fixture.captured_paths("created").len(),
        1,
        "a committed create must not be repeated"
    );
    assert_eq!(fixture.last_record()["status"], "succeeded");
    assert_ownership_released(&fixture);
}

#[test]
fn checkpoint_retry_create_after_transient_read_waits_for_absence() {
    let fixture = Fixture::new(None);
    let output = fixture.local("create-transient-then-transient-read");
    assert!(output.status.success(), "{}", visible(&output));
    assert_reread_before_second_write(&fixture, "create");
    assert_eq!(fixture.captured_paths("created").len(), 2);
    assert_eq!(fixture.last_record()["status"], "succeeded");
    assert_ownership_released(&fixture);
}

#[test]
fn checkpoint_retry_create_transient_reads_exhaust_without_second_write() {
    let fixture = Fixture::new(None);
    let output = fixture.local("create-transient-reads-exhausted");
    let message = visible(&output);
    assert!(!output.status.success(), "{message}");
    assert!(message.contains("after 3 attempts"), "{message}");
    assert!(message.contains("i/o timeout"), "{message}");
    assert_eq!(fixture.captured_paths("created").len(), 1);
    assert!(fixture.helm_upgrades().is_empty());
}

#[test]
fn checkpoint_retry_committed_release_after_transient_read_is_adopted() {
    let fixture = Fixture::new(None);
    let output = fixture.local("release-committed-then-transient-read");
    assert!(output.status.success(), "{}", visible(&output));
    assert_eq!(
        fixture
            .patches()
            .iter()
            .filter(|patch| is_release_patch(patch))
            .count(),
        1
    );
    assert_eq!(fixture.last_record()["status"], "succeeded");
    assert_ownership_released(&fixture);
}

// T8(b) -- plan edge 10. Only the checkpoint write that FOLLOWS a failed
// Converge fails. Every earlier write succeeds, so the run reaches Converge,
// fails it on stale images, and then loses the failure checkpoint.
//
// The convergence failure is the verdict the operator must act on. A persist
// error raised with `?` from the `PhaseOutcome::Failed` arm would replace it
// with a checkpoint message and drop the `ClusterUpgradeOutput` entirely --
// no phase, no convergence payload, no fail_forward. This asserts the phase
// failure is still the structured verdict and the persist error travels
// beside it.
#[test]
fn persist_failure_after_converge_does_not_mask_the_phase_failure() {
    let fixture = Fixture::new(None);
    let output = fixture.local("converge-then-persist-fails");
    let json = json(&output);
    assert_eq!(
        json["status"], "failed",
        "the phase failure is the verdict: {json}"
    );
    assert_eq!(
        json["phase"], "converge",
        "the persist error must not rename the failing phase: {json}"
    );
    assert_eq!(
        json["convergence"]["images"], false,
        "the convergence payload must survive the lost checkpoint: {json}"
    );
    assert!(
        json["fail_forward"].is_object(),
        "the operator still needs one bounded recovery path: {json}"
    );
    assert!(
        visible(&output).contains("checkpoint"),
        "the persist failure must travel alongside the phase failure: {}",
        visible(&output)
    );
}

// T9 -- #2299 "reject ambiguous conflicts before cluster mutation". The two
// cases differ ONLY in the extraEnv value: 999 contradicts the first-class
// `worker.runnerTotalTimeoutSeconds: 120` and is unresolvable; 120 agrees with
// it and migrates cleanly. Without the second case this test would prove
// nothing beyond "Validate always refuses".
#[test]
fn ambiguous_config_conflict_refuses_before_mutation() {
    let conflicting = Fixture::new(Some(&conflict_values("999").to_string()));
    let output = conflicting.local("healthy");
    assert!(
        !output.status.success(),
        "an ambiguous conflict must refuse: {}",
        stdout(&output)
    );
    assert!(
        conflicting.helm_upgrades().is_empty(),
        "refusal must precede mutation: {:?}",
        conflicting.argv()
    );

    // The control: same shape, no contradiction.
    let agreeing = Fixture::new(Some(&conflict_values("120").to_string()));
    let output = agreeing.local("healthy");
    assert_eq!(
        agreeing.helm_upgrades().len(),
        1,
        "a legacy extraEnv that AGREES with its successor must still upgrade: {:?} / {}",
        agreeing.argv(),
        stderr(&output)
    );
    let values = agreeing.values(1);
    assert!(
        !values.contains("CURIE_RUNNER_TOTAL_TIMEOUT_S"),
        "the redundant extraEnv entry must be dropped, not carried forward: {values}"
    );
}

fn conflict_values(extra_env_value: &str) -> Value {
    serde_json::json!({
        "config": {"schemaVersion": "0.8.4"},
        "worker": {
            "runnerTotalTimeoutSeconds": 120,
            "extraEnv": [{"name": "CURIE_RUNNER_TOTAL_TIMEOUT_S", "value": extra_env_value}]
        }
    })
}

// T10 -- #2299 "migrate legacy extraEnv entries" and "merge new target defaults
// without dropping prior operator overrides": the values file helm is HANDED is
// the evidence, not an in-process return value.
#[test]
fn retained_values_are_migrated_before_helm_sees_them() {
    let fixture = Fixture::new(Some(V084));
    let output = fixture.local("healthy");
    assert!(
        !fixture.helm_upgrades().is_empty(),
        "nothing was applied: {} / {}",
        stdout(&output),
        stderr(&output)
    );
    let values = values_doc(&fixture.values(1));
    assert_eq!(
        values.pointer("/worker/runnerTotalTimeoutSeconds"),
        Some(&serde_json::json!(120)),
        "legacy extraEnv must become the first-class key, carrying the operator's own value: {values}"
    );
    assert!(
        !extra_env_names(&values).contains(&"CURIE_RUNNER_TOTAL_TIMEOUT_S".to_string()),
        "the promoted entry must be gone from every extraEnv list: {values}"
    );
    assert!(
        extra_env_names(&values).contains(&"PROVIDER_BASE_URL".to_string()),
        "an unrelated operator override must survive the merge: {values}"
    );
    assert!(
        values.pointer("/config/schemaVersion").is_some(),
        "the migrated overlay must persist the configuration schema version: {values}"
    );
}

// T11 -- #2299 "preserve external Secret names byte-for-byte" / "never restore
// an inline value".
#[test]
fn external_secret_references_survive_byte_for_byte() {
    let fixture = Fixture::new(Some(V084));
    fixture.local("healthy");
    let values = values_doc(&fixture.values(1));
    assert_eq!(
        values.pointer("/dispatcher/slack/botTokenExistingSecret"),
        Some(&Value::String("acme-slack".into())),
        "the external Secret name must survive byte-for-byte: {values}"
    );
    assert_eq!(
        values.pointer("/dispatcher/slack/botTokenExistingSecretKey"),
        Some(&Value::String("botToken".into())),
        "the external Secret key must survive byte-for-byte: {values}"
    );
    assert!(
        !fixture.values(1).contains(SLACK_TOKEN),
        "an inline credential must never be restored beside its Secret ref: {values}"
    );
}

// T12 -- #2299 "plan/apply idempotent", as a RESUME rather than two runs of the
// same input (plan edge 11).
//
// The first run migrates the retained v0.8.5 overlay and hands helm the result.
// The recording helm then RETAINS that result, so the second run's
// `helm get values` returns the first run's own migrated `-f` payload -- and
// the checkpoint seeded between the runs stops Apply from being skipped as a
// same-version no-op. Re-migrating already migrated output must change nothing.
// Two runs against an unchanged fixture would go green even if migration were
// not idempotent at all, because both would migrate the same original input.
#[test]
fn resumed_upgrade_remigrates_its_own_output_without_change() {
    let fixture = Fixture::new(Some(V085));
    let first = fixture.local("healthy");
    let once = fixture.values(1);
    assert!(
        values_doc(&once)
            .pointer("/worker/runnerTotalTimeoutSeconds")
            .is_some(),
        "the first run must actually have migrated something: {once} / {}",
        stderr(&first)
    );

    // Resume with Apply still outstanding, so the second run re-reads and
    // re-migrates the retained (already migrated) overlay. This deliberately
    // seeds the pre-#2830 `"drain"` phase name (rather than the current
    // `"drain_preflight"`) so a full resume through the real binary also pins
    // that a checkpoint an older binary wrote still resumes correctly.
    fixture.seed_checkpoint(&checkpoint_through(
        &["plan", "validate", "drain", "checkpoint", "migrate"],
        true,
    ));
    let second = fixture.local("healthy");
    assert_eq!(
        fixture.helm_upgrades().len(),
        2,
        "the resume must reach Apply again: {:?} / {}",
        fixture.argv(),
        stderr(&second)
    );
    let twice = fixture.values(2);
    assert_eq!(
        once, twice,
        "re-migrating an already migrated document must change nothing"
    );
}

// T13 -- #2299/#2300 redaction. Ruling 10: `--dry-run` exposing
// `config.schemaVersion` on the plan is DEFERRED out of this PR, so this test
// asserts only credential absence. The overlay's persisted schema version is
// pinned by T10, where the migration output is the subject.
#[test]
fn upgrade_output_contains_no_credential_value() {
    let fixture = Fixture::new(Some(V084));
    let output = fixture.local("healthy");
    let reachable = format!("{}{}", visible(&output), fixture.persisted_payloads());
    for secret in [SLACK_TOKEN, "sk-ant-test-must-not-leak"] {
        assert!(
            !reachable.contains(secret),
            "credential value reached output or the persisted record: {reachable}"
        );
    }
}

// T14 -- pins `generations` to an observed controller generation. The live
// Deployment's `status.observedGeneration` lags `metadata.generation`; images,
// replicas, hooks and selectors all agree, so a hardcoded `generations: true`
// (or a `generations` bound to any other facet) fails here.
#[test]
fn stale_generation_fails_only_the_generations_facet() {
    let fixture = Fixture::new(None);
    let output = fixture.local("stale-generation");
    let json = json(&output);
    observed_for_real(&fixture);
    only_false(&json, &["generations"]);
    assert_eq!(json["status"], "failed", "{json}");
    assert_eq!(json["phase"], "converge", "{json}");
}

// T15 -- pins `replicas`, and pins that it is NOT `unavailable_zero`.
// `updatedReplicas` lags desired while `unavailableReplicas` is genuinely 0,
// so `replicas` must be false and `unavailable_zero` must stay true. A
// hardcoded `replicas: true`, or the old `unavailable_zero: replicas` alias,
// fails on one half or the other.
#[test]
fn replica_count_mismatch_fails_only_the_replicas_facet() {
    let fixture = Fixture::new(None);
    let output = fixture.local("stale-replicas");
    let json = json(&output);
    observed_for_real(&fixture);
    only_false(&json, &["replicas"]);
    assert_eq!(json["status"], "failed", "{json}");
    assert_eq!(json["phase"], "converge", "{json}");
}

// T16 -- the mirror of T15 and the reason `unavailable_zero` is its own facet:
// updated == ready == total == desired, but one replica is unavailable.
// `replicas` stays true and `unavailable_zero` alone goes false, so neither
// flag can be a literal or an alias of the other.
#[test]
fn unavailable_replicas_fail_only_the_unavailable_facet() {
    let fixture = Fixture::new(None);
    let output = fixture.local("unavailable-replicas");
    let json = json(&output);
    observed_for_real(&fixture);
    only_false(&json, &["unavailable_zero"]);
    assert_eq!(json["status"], "failed", "{json}");
    assert_eq!(json["phase"], "converge", "{json}");
}

// T17 -- an observation that could not be MADE determines NO named property.
// The workloads read exits non-zero (a command failure, not a terminal
// cluster condition), so every named sub-flag must read false -- `holds` is
// closed-world, and leaving the facets untagged would report seven observed
// truths off a read that never happened. The read's own error text, not the
// generic converge message, must reach `fail_forward.reason`.
#[test]
fn an_unmakeable_observation_determines_no_facet() {
    let fixture = Fixture::new(None);
    let output = fixture.local("workloads-unreadable");
    let json = json(&output);
    only_false(&json, &FACETS);
    assert_eq!(json["status"], "failed", "{json}");
    assert_eq!(json["phase"], "converge", "{json}");
    let reason = json["fail_forward"]["reason"]
        .as_str()
        .unwrap_or_else(|| panic!("no fail_forward reason: {json}"));
    assert!(
        reason.contains("read target workloads and pods"),
        "the failed read must be named, not replaced by the generic converge message: {reason}"
    );
    assert!(
        reason.contains("inspect Helm/Kubernetes access and retry"),
        "the observer's recovery hint must survive into fail_forward: {reason}"
    );
}

// T18 -- F4: `helm get values` failing with stderr that merely CONTAINS
// "not found" (here a missing namespace) leaves the retained overlay unknown,
// not absent. Proceeding would run `helm upgrade` with no `-f` and silently
// drop every retained operator value, so this must fail closed before any
// mutation.
#[test]
fn an_unreadable_retained_overlay_fails_closed() {
    let fixture = Fixture::new(None);
    let output = fixture.local("values-read-fails");
    assert!(
        !output.status.success(),
        "an unknown retained overlay must not report success: {}",
        stdout(&output)
    );
    assert!(
        fixture.helm_upgrades().is_empty(),
        "nothing may be mutated while the retained values are unknown: {:?}",
        fixture.argv()
    );
    assert!(
        visible(&output).contains("retained helm values"),
        "the refusal must name the unreadable retained values: {}",
        visible(&output)
    );
}

// T19 -- R7: the overlay is read ONCE, before the lifecycle, and Apply hands
// helm that stored document. The fake serves a DIFFERENT values document on
// every `helm get values` after the first, so a re-read inside Apply would
// visibly swap the payload. Both halves are asserted: the `-f` document is the
// one read at Validate, and `helm get values` appears exactly once in the argv
// log.
#[test]
fn the_overlay_is_read_once_and_apply_uses_the_stored_one() {
    let fixture = Fixture::new(None);
    let output = fixture.local("values-drift");
    assert_eq!(
        fixture.helm_upgrades().len(),
        1,
        "Apply must run for this to prove anything: {:?} / {}",
        fixture.argv(),
        stderr(&output)
    );
    let values = fixture.values(1);
    let names = extra_env_names(&values_doc(&values));
    assert!(
        names.contains(&"FIRST_READ_ONLY".to_string()),
        "helm must be handed the overlay read at Validate: {values}"
    );
    assert!(
        !names.contains(&"SECOND_READ_MUST_NOT_WIN".to_string()),
        "a second `helm get values` must not be the source of the -f payload: {values}"
    );
    let reads = fixture
        .argv()
        .into_iter()
        .filter(|call| {
            call.len() >= 3
                && call[..3] == ["helm", "get", "values"]
                && !call.iter().any(|arg| arg == "--all")
        })
        .count();
    assert_eq!(
        reads,
        1,
        "the retained overlay must be read exactly once: {:?}",
        fixture.argv()
    );
}

/// #2301 -- `--dry-run` must plan the refusal the real run would hit. Both
/// pre-mutation inputs are read-only, so a dry run computes them; a clean
/// nine-phase plan for an upgrade that cannot happen is the defect.
#[test]
fn dry_run_plans_the_chart_refusal_without_mutating() {
    let fixture = Fixture::new(None);
    let output = fixture.run_with(
        "local-chart-mismatch",
        "0.9.0",
        "charts/curie",
        &["--dry-run"],
    );
    let plan = json(&output)["plan"].to_string();
    assert!(
        plan.contains("refusal") && plan.contains("0.8.7") && plan.contains("0.9.0"),
        "the dry-run plan must surface the Validate refusal: {plan}"
    );
    assert!(
        fixture.helm_upgrades().is_empty(),
        "a dry run must mutate nothing: {:?}",
        fixture.argv()
    );
}

/// #2299 -- the redacted plan must carry the configuration schema version it
/// migrates from and to, and must never carry a credential value.
#[test]
fn dry_run_plan_carries_the_config_schema_version() {
    let fixture = Fixture::new(Some(V084));
    let output = fixture.run_with("healthy", "0.9.0", "charts/curie", &["--dry-run"]);
    let plan = json(&output)["plan"].to_string();
    assert!(
        plan.contains("config schema: 0.8.6 -> 0.9.0"),
        "the plan must name the source and target configuration schema: {plan}"
    );
    assert!(
        !plan.contains(SLACK_TOKEN),
        "the plan must stay redacted: {plan}"
    );
    assert!(
        fixture.helm_upgrades().is_empty(),
        "a dry run must mutate nothing: {:?}",
        fixture.argv()
    );
}

/// #2301 -- the printed plan's helm line must BE the command. Compares the
/// dry-run plan's helm line against the argv the mutating run records, for a
/// local chart (no `--version`) and a resolvable ref (`--version` in both).
#[test]
fn dry_run_helm_line_matches_the_recorded_upgrade_argv() {
    for chart in ["charts/curie", "oci://example.invalid/curie"] {
        let planner = Fixture::new(None);
        let planned = json(&planner.run_with("healthy", "0.9.0", chart, &["--dry-run"]));
        let line = planned["plan"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .find(|line| line.starts_with("helm upgrade "))
            .unwrap_or_else(|| panic!("no helm line in {planned}"))
            .to_string();

        let mutator = Fixture::new(None);
        let output = mutator.run("healthy", "0.9.0", chart);
        let upgrades = mutator.helm_upgrades();
        assert_eq!(
            upgrades.len(),
            1,
            "{:?} / {}",
            mutator.argv(),
            stderr(&output)
        );
        // #2863: the planned line is the whole command. Only the `-f`
        // tempfile path differs, and the plan names it by placeholder.
        let mut executed = upgrades[0].clone();
        if let Some(at) = executed.iter().position(|arg| arg == "-f") {
            executed[at + 1] = "<retained-values>".into();
        }
        assert_eq!(
            line,
            executed.join(" "),
            "planned line must be the executed command: {:?}",
            upgrades[0]
        );
        let pinned = line.contains("--version 0.9.0");
        assert_eq!(
            pinned,
            chart.starts_with("oci://"),
            "--version must show exactly when passed: {line}"
        );
    }
}

#[test]
fn raised_drain_budget_uses_exact_overlay_in_plan_and_apply() {
    let overlay = r#"{"worker":{"upgradeDrain":{"timeoutSeconds":2000},"terminationGracePeriodSeconds":4000}}"#;
    let planned = Fixture::new(Some(overlay));
    let dry = planned.run_with("healthy", "0.9.0", "charts/curie", &["--dry-run"]);
    assert!(dry.status.success(), "{}", visible(&dry));
    let plan = json(&dry)["plan"].as_array().unwrap().clone();
    let line = plan
        .iter()
        .filter_map(Value::as_str)
        .find(|line| line.starts_with("helm upgrade "))
        .expect("Helm plan line");
    assert!(line.contains("--timeout 6180s"), "{line}");
    assert_eq!(planned.helm_upgrades().len(), 0);

    let applied = Fixture::new(Some(overlay));
    let output = applied.run("healthy", "0.9.0", "charts/curie");
    assert!(output.status.success(), "{}", visible(&output));
    let upgrades = applied.helm_upgrades();
    assert_eq!(upgrades.len(), 1, "{:?}", applied.argv());
    let mut executed = upgrades[0].clone();
    let values_at = executed.iter().position(|arg| arg == "-f").unwrap();
    executed[values_at + 1] = "<retained-values>".into();
    assert_eq!(executed.join(" "), line);
    assert_eq!(
        fs::read_to_string(applied.0.path().join("render-values-1.json")).unwrap(),
        applied.values(1),
        "the timeout render and Apply must use the same migrated overlay"
    );
    assert!(
        applied.argv().iter().any(|call| {
            call.first().map(String::as_str) == Some("helm")
                && call.get(1).map(String::as_str) == Some("template")
                && call.iter().any(|arg| arg == "--is-upgrade")
                && !call.iter().any(|arg| arg == "--show-only")
        }),
        "the timeout must come from a full upgrade render: {:?}",
        applied.argv()
    );
}

#[test]
fn absent_drain_job_keeps_the_helm_timeout_floor() {
    for overlay in [
        r#"{"worker":{"deploy":false}}"#,
        r#"{"worker":{"upgradeDrain":{"enabled":false}}}"#,
    ] {
        let fixture = Fixture::new(Some(overlay));
        let output = fixture.run("healthy", "0.9.0", "charts/curie");
        assert!(output.status.success(), "{}", visible(&output));
        let upgrades = fixture.helm_upgrades();
        assert_eq!(upgrades.len(), 1, "{:?}", fixture.argv());
        assert!(upgrades[0]
            .windows(2)
            .any(|pair| pair == ["--timeout", "15m"]));
    }
}

#[test]
fn malformed_drain_timeout_metadata_refuses_before_apply() {
    for scenario in [
        "drain-annotation-missing",
        "drain-annotation-invalid",
        "drain-render-fails",
    ] {
        let fixture = Fixture::new(None);
        let output = fixture.run(scenario, "0.9.0", "charts/curie");
        assert!(!output.status.success(), "{scenario}: {}", visible(&output));
        assert!(
            fixture.helm_upgrades().is_empty(),
            "{scenario}: {:?}",
            fixture.argv()
        );
        assert!(
            visible(&output).contains("target upgrade drain Job")
                || visible(&output).contains("could not render requested chart and values"),
            "{scenario}: {}",
            visible(&output)
        );
    }
}

fn is_alembic_current(call: &[String]) -> bool {
    call.first().map(String::as_str) == Some("kubectl")
        && call.iter().any(|arg| arg == "exec")
        && call.iter().any(|arg| arg == "alembic")
        && call.iter().any(|arg| arg == "current")
}

fn is_schema_compat_template(call: &[String]) -> bool {
    if call.first().map(String::as_str) != Some("helm")
        || call.get(1).map(String::as_str) != Some("template")
    {
        return false;
    }
    call.windows(2)
        .any(|pair| pair[0] == "--show-only" && pair[1] == "templates/schema-compat.yaml")
        || call
            .iter()
            .any(|arg| arg == "--show-only=templates/schema-compat.yaml")
}

fn is_schema_compat_configmap_get(call: &[String]) -> bool {
    call.len() >= 3
        && call[0] == "kubectl"
        && call[1] == "get"
        && call[2] == "configmap"
        && call.iter().any(|arg| arg.contains("schema-compat"))
}

fn overlay_sets_forward_only(fixture: &Fixture) -> bool {
    let upgrades = fixture.helm_upgrades();
    if upgrades.is_empty() {
        return false;
    }
    let argv = upgrades[0].join(" ");
    if argv.contains("forwardOnly") || argv.contains("forward-only") {
        return true;
    }
    fs::read_to_string(fixture.0.path().join("values-1.yaml"))
        .map(|text| text.contains("forwardOnly") || text.contains("forward-only"))
        .unwrap_or(false)
}

/// #2588 -- an unknown live revision refuses at Validate with zero `helm
/// upgrade`. Current LiveHost ignores schema, so this fails until the bind.
#[test]
fn incompatible_live_revision_refuses_before_helm_upgrade() {
    let fixture = Fixture::new(None);
    let output = fixture.local("schema-incompatible");
    assert!(
        !output.status.success(),
        "live revision 0099 must refuse the target schema: {} / {}",
        stdout(&output),
        stderr(&output)
    );
    assert!(
        fixture.helm_upgrades().is_empty(),
        "schema refusal must precede mutation: {:?}",
        fixture.argv()
    );
    let message = visible(&output).to_lowercase();
    assert!(
        message.contains("compatibility")
            || message.contains("schema")
            || message.contains("revision"),
        "refusal must name compatibility/schema/revision: {}",
        visible(&output)
    );
}

/// #2588 -- pending contract 0041 refuses and names `--forward-only`.
#[test]
fn pending_contract_refuses_and_names_forward_only() {
    let fixture = Fixture::new(None);
    let output = fixture.local("schema-contract");
    assert!(
        !output.status.success(),
        "pending contract 0041 must refuse without --forward-only: {} / {}",
        stdout(&output),
        stderr(&output)
    );
    assert!(
        fixture.helm_upgrades().is_empty(),
        "contract refusal must precede mutation: {:?}",
        fixture.argv()
    );
    assert!(
        visible(&output).contains("--forward-only"),
        "refusal must name --forward-only: {}",
        visible(&output)
    );
}

/// #2588 -- a resume that already completed Validate still refuses a freshly
/// computed contract migration and must not skip to Apply.
#[test]
fn resume_after_validate_still_refuses_fresh_schema_contract() {
    let fixture = Fixture::new(None).checkpoint(&checkpoint_through(&["plan", "validate"], true));
    let output = fixture.local("schema-contract");
    assert!(
        !output.status.success(),
        "resume without --forward-only must refuse a pending contract: {} / {}",
        stdout(&output),
        stderr(&output)
    );
    assert!(
        fixture.helm_upgrades().is_empty(),
        "fresh schema refusal must precede mutation: {:?}",
        fixture.argv()
    );
    assert!(
        visible(&output).contains("--forward-only"),
        "refusal must name --forward-only: {}",
        visible(&output)
    );
}

fn assert_connector_caller_refusal(fixture: &Fixture, output: &Output) {
    let text = visible(output);
    assert!(
        !output.status.success(),
        "an installed release without a retained caller pair must refuse: {text}"
    );
    assert!(
        text.contains("connector_caller_pair_required"),
        "the refusal must have its named reason: {text}"
    );
    assert!(
        text.contains("curie cluster up --namespace ns --release rel"),
        "the refusal must name the repair command for this installation: {text}"
    );
    assert!(
        fixture.helm_upgrades().is_empty(),
        "caller refusal must precede Helm upgrade: {:?}",
        fixture.argv()
    );
    assert!(
        !fixture.issued(&["kubectl", "get", "deploy", "rel-worker"]),
        "caller refusal must precede the drain preflight: {:?}",
        fixture.argv()
    );
    assert!(
        !fixture.argv().iter().any(|call| {
            argv_starts(call, &["kubectl", "exec"])
                && call
                    .iter()
                    .any(|arg| matches!(arg.as_str(), "upgrade" | "downgrade" | "stamp"))
        }),
        "caller refusal must precede database mutation: {:?}",
        fixture.argv()
    );
    assert!(
        fixture
            .patches()
            .iter()
            .all(|patch| !is_record_patch(patch)),
        "caller refusal must not persist an upgrade record: {:?}",
        fixture.patches()
    );
    assert!(
        fixture
            .created()
            .iter()
            .all(|config_map| config_map.pointer("/data/record").is_none()),
        "ownership creation must not create an upgrade record: {:?}",
        fixture.created()
    );
}

#[test]
fn installed_release_without_connector_caller_pair_refuses_before_mutation() {
    for values in [
        serde_json::json!({}),
        serde_json::json!({"connectorCaller": {}}),
        serde_json::json!({
            "api": {"existingSecret": "acme-api-secret"},
            "connectorCaller": {"existingSecret": " ", "signingKey": "", "verifyKey": ""}
        }),
    ] {
        let fixture = Fixture::new(None);
        fixture.set_retained(&values);
        let output = fixture.local("healthy");
        assert_connector_caller_refusal(&fixture, &output);
    }
}

#[test]
fn installed_release_with_half_connector_caller_pair_refuses_before_mutation() {
    for caller in [
        serde_json::json!({"signingKey": "synthetic-signing-key"}),
        serde_json::json!({"verifyKey": "synthetic-verify-key"}),
        serde_json::json!({"signingKey": "synthetic-signing-key", "verifyKey": " "}),
        serde_json::json!({"signingKey": "", "verifyKey": "synthetic-verify-key"}),
    ] {
        let values = serde_json::json!({"connectorCaller": caller});
        let fixture = Fixture::new(Some(&values.to_string()));
        let output = fixture.local("healthy");
        assert_connector_caller_refusal(&fixture, &output);
    }
}

#[test]
fn dry_run_without_connector_caller_pair_refuses_without_mutating() {
    let fixture = Fixture::new(None);
    fixture.set_retained(&serde_json::json!({}));
    let output = fixture.run_with("healthy", "0.9.0", "charts/curie", &["--dry-run"]);
    assert_connector_caller_refusal(&fixture, &output);
    assert!(mutating_calls(&fixture).is_empty(), "{:?}", fixture.argv());
    assert!(
        json(&output)["plan"]
            .as_array()
            .unwrap()
            .iter()
            .any(|line| {
                line.as_str().is_some_and(|line| {
                    line.contains("refusal at validate")
                        && line.contains("connector_caller_pair_required")
                })
            }),
        "the dry run must include the refusal in its plan: {}",
        stdout(&output)
    );
}

#[test]
fn cold_release_dry_run_without_connector_caller_pair_refuses_without_fetching() {
    let fixture = Fixture::new(None);
    fixture.set_retained(&serde_json::json!({}));
    let output = fixture.run_without_chart_with(
        "healthy",
        "0.9.0",
        fixture.0.path(),
        true,
        &["--dry-run"],
        &[],
    );
    assert_connector_caller_refusal(&fixture, &output);
    assert!(mutating_calls(&fixture).is_empty(), "{:?}", fixture.argv());
    assert!(
        !fixture.cache_home().exists(),
        "caller refusal must not download the target chart"
    );
}

#[test]
fn same_version_without_connector_caller_pair_refuses_before_mutation() {
    let fixture = Fixture::new(None);
    fixture.set_retained(&serde_json::json!({}));
    let output = fixture.local("resumed-applied");
    assert_connector_caller_refusal(&fixture, &output);
}

#[test]
fn resume_after_validate_without_connector_caller_pair_preserves_checkpoint_record() {
    let record = checkpoint_through(&["plan", "validate"], false);
    let fixture = Fixture::new(None).checkpoint(&record);
    fixture.set_retained(&serde_json::json!({}));
    let retained_record = fixture.config_map_state()["data"]["record"].clone();
    let output = fixture.local("healthy");
    assert_connector_caller_refusal(&fixture, &output);
    assert_eq!(
        fixture.config_map_state()["data"]["record"],
        retained_record,
        "a fresh caller refusal must preserve the completed Validate record"
    );
}

#[test]
fn retained_connector_caller_secret_and_inline_pair_survive_upgrade_unchanged() {
    for caller in [
        serde_json::json!({
            "existingSecret": "acme-external-caller",
            "signingKeyKey": "private-key",
            "verifyKeyKey": "public-key"
        }),
        serde_json::json!({
            "existingSecret": "",
            "signingKey": " synthetic signing key ",
            "verifyKey": " synthetic verify key "
        }),
    ] {
        let values = serde_json::json!({"connectorCaller": caller});
        let fixture = Fixture::new(Some(&values.to_string()));
        let output = fixture.local("healthy");
        assert!(output.status.success(), "{}", visible(&output));
        assert_eq!(fixture.helm_upgrades().len(), 1, "{:?}", fixture.argv());
        let applied = values_doc(&fixture.values(1));
        assert_eq!(
            applied.get("connectorCaller"),
            values.get("connectorCaller"),
            "the supplied caller material must remain unchanged: {applied}"
        );
        for key in ["signingKey", "verifyKey"] {
            if let Some(value) = caller.get(key).and_then(Value::as_str) {
                assert!(
                    !visible(&output).contains(value)
                        && !fixture.persisted_payloads().contains(value),
                    "inline caller credentials must stay out of output and checkpoint records"
                );
            }
        }
    }
}

const LAYER_BOT: &str = "ghcr.io/acme/acme-bot-runner@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const LAYER_OTHER: &str = "ghcr.io/acme/acme-other-runner@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

/// #3849: a retained layered digest is removed from the values Helm applies.
/// Sibling settings and credentials stay. Convergence and the canary still pass.
/// The null override that the chart renders as `<nil>` is not passed.
#[test]
fn upgrade_omits_stale_runner_layers_and_keeps_credentials() {
    let values = serde_json::json!({
        "agentSandbox": {
            "runnerImages": {
                "acme-bot": LAYER_BOT,
                "acme-other": LAYER_OTHER
            },
            "connectorSecrets": {"acme-bot": {"API_TOKEN": "acme-secret-name"}}
        },
        "api": {"existingSecret": "acme-api-credentials"}
    });
    let fixture = Fixture::new(Some(&values.to_string()));
    let output = fixture.local("healthy");
    assert!(output.status.success(), "{}", visible(&output));
    let body = json(&output);
    assert_eq!(body["status"], "succeeded", "{body}");
    assert_eq!(body["convergence"]["exact"], true, "{body}");
    assert_eq!(body["canary"]["passed"], true, "{body}");
    let applied = values_doc(&fixture.values(1));
    assert!(
        applied
            .pointer("/agentSandbox/runnerImages/acme-bot")
            .is_none(),
        "stale acme-bot layer must be removed: {applied}"
    );
    assert!(
        applied
            .pointer("/agentSandbox/runnerImages/acme-other")
            .is_none(),
        "every layer stops matching when the runner cannot be proved: {applied}"
    );
    let images = applied.pointer("/agentSandbox/runnerImages");
    assert!(
        images.is_none()
            || images.is_some_and(|node| node.as_object().is_some_and(|map| map.is_empty())),
        "runnerImages must not keep a null or stale entry: {images:?}"
    );
    assert_eq!(
        applied
            .pointer("/agentSandbox/connectorSecrets/acme-bot/API_TOKEN")
            .and_then(Value::as_str),
        Some("acme-secret-name"),
        "{applied}"
    );
    assert_eq!(
        applied
            .pointer("/api/existingSecret")
            .and_then(Value::as_str),
        Some("acme-api-credentials"),
        "{applied}"
    );
    let upgrades = fixture.helm_upgrades();
    assert_eq!(upgrades.len(), 1, "{:?}", fixture.argv());
    assert!(
        upgrades[0].iter().all(|arg| !arg.contains("=null")),
        "helm argv must not set a null digest: {:?}",
        upgrades[0]
    );
    assert_retired_after_apply(&fixture, &["acme-bot", "acme-other"]);
}

/// The CRD `live_canary` reads the rendered runner images from (#4321).
const SANDBOX_TEMPLATES: &str = "sandboxtemplates.extensions.agents.x-k8s.io";
/// The project's published dark factory layer the v0.8.6 install was bound to.
const STOCK_OLD: &str = "ghcr.io/curie-eng/curie-dark-factory-runner@sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";
const STOCK_REPOSITORY: &str = "ghcr.io/curie-eng/curie-dark-factory-runner";
const STOCK_LAYER_PATH: &str = "/v2/curie-eng/curie-dark-factory-runner/manifests/0.9.0";
const STOCK_BASE_PATH: &str = "/v2/curie-eng/curie-runner/manifests/0.9.0";
/// The anonymous pull token the stub issues and then requires.
const STOCK_TOKEN: &str = "anonymous-pull-token";

/// The OCI image indexes GHCR serves for `curie-dark-factory-runner:0.9.0`
/// and `curie-runner:0.9.0`: `application/vnd.oci.image.index.v1+json`,
/// schemaVersion 2, one manifest per platform. `published_index_digest` takes
/// the sha256 of these exact bytes as the digest, as GHCR does. The stub
/// follows `example_dark_factory_render.rs` and `support/oci_registry_stub.rs`.
const STOCK_LAYER_INDEX: &str = concat!(
    r#"{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","#,
    r#""manifests":[{"mediaType":"application/vnd.oci.image.manifest.v1+json","#,
    r#""digest":"sha256:4444444444444444444444444444444444444444444444444444444444444444","#,
    r#""size":2101,"platform":{"architecture":"amd64","os":"linux"}},"#,
    r#"{"mediaType":"application/vnd.oci.image.manifest.v1+json","#,
    r#""digest":"sha256:5555555555555555555555555555555555555555555555555555555555555555","#,
    r#""size":2101,"platform":{"architecture":"arm64","os":"linux"}}]}"#
);
const STOCK_BASE_INDEX: &str = concat!(
    r#"{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","#,
    r#""manifests":[{"mediaType":"application/vnd.oci.image.manifest.v1+json","#,
    r#""digest":"sha256:6666666666666666666666666666666666666666666666666666666666666666","#,
    r#""size":1876,"platform":{"architecture":"amd64","os":"linux"}},"#,
    r#"{"mediaType":"application/vnd.oci.image.manifest.v1+json","#,
    r#""digest":"sha256:7777777777777777777777777777777777777777777777777777777777777777","#,
    r#""size":1876,"platform":{"architecture":"arm64","os":"linux"}}]}"#
);

fn index_digest(body: &str) -> String {
    let hex: String = Sha256::digest(body.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!("sha256:{hex}")
}

/// The layer published for 0.9.0, digest pinned, as the rebind must bind it.
fn stock_new() -> String {
    format!("{STOCK_REPOSITORY}@{}", index_digest(STOCK_LAYER_INDEX))
}

/// The platform runner the 0.9.0 chart renders, digest pinned.
fn platform_runner() -> String {
    format!(
        "ghcr.io/curie-eng/curie-runner@{}",
        index_digest(STOCK_BASE_INDEX)
    )
}

/// An anonymous GHCR: `/token?service=ghcr.io&scope=repository:<path>:pull`
/// answers `{"token": ...}`, and `/v2/<path>/manifests/<tag>` answers the
/// index to that bearer. The platform runner is always published; the dark
/// factory layer only when `layer_published`.
fn stock_registry(layer_published: bool) -> MockServer {
    serve(move |request| {
        if request.path.starts_with("/token?") && request.path.contains("service=ghcr.io") {
            return Response::json(200, &format!(r#"{{"token":"{STOCK_TOKEN}"}}"#));
        }
        if request.header("authorization") != Some(format!("Bearer {STOCK_TOKEN}").as_str()) {
            return Response::json(401, r#"{"errors":[{"code":"UNAUTHORIZED"}]}"#);
        }
        let body = match request.path.as_str() {
            STOCK_BASE_PATH => STOCK_BASE_INDEX,
            STOCK_LAYER_PATH if layer_published => STOCK_LAYER_INDEX,
            _ => return Response::json(404, r#"{"errors":[{"code":"MANIFEST_UNKNOWN"}]}"#),
        };
        Response {
            status: 200,
            content_type: "application/vnd.oci.image.index.v1+json".into(),
            body: body.as_bytes().to_vec(),
        }
    })
}

/// A v0.8.6 install with one agent on the stock layer and one owner-built
/// agent, upgrading to a 0.9.0 chart whose runner is digest pinned. The
/// installed runner stays unknown (the recording `helm history` fails before
/// Apply), which counts as a change for both.
fn stock_fixture() -> Fixture {
    let values = serde_json::json!({
        "agentSandbox": {
            "runnerImages": {
                "acme-bot": LAYER_BOT,
                "dark-factory": STOCK_OLD
            },
            "connectorSecrets": {"dark-factory": {"GITHUB_APP_KEY": "dark-factory-app"}}
        }
    });
    let fixture = Fixture::new(Some(&values.to_string()));
    fixture.set_chart_values(&serde_json::json!({
        "agentSandbox": {"runner": {
            "image": "ghcr.io/curie-eng/curie-runner",
            "digest": index_digest(STOCK_BASE_INDEX)
        }}
    }));
    fixture
}

fn run_stock(fixture: &Fixture, scenario: &str, registry: &str, extra: &[&str]) -> Output {
    fixture.run_with_env(
        scenario,
        "0.9.0",
        "charts/curie",
        extra,
        &[("CURIE_TEST_SRE_BOT_REGISTRY_ENDPOINT", registry)],
    )
}

fn plan_line(body: &Value, prefix: &str) -> String {
    body["plan"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .find(|line| line.starts_with(prefix))
        .unwrap_or_else(|| panic!("no plan line starting {prefix:?}: {body}"))
        .to_string()
}

fn retirement(agent: &str) -> String {
    format!("retire SandboxClaims of agent {agent} whose runner is not the planned layer")
}

fn claim_deletes(fixture: &Fixture) -> Vec<Vec<String>> {
    fixture
        .argv()
        .into_iter()
        .filter(|call| argv_starts(call, &["kubectl", "-n", "ns", "delete", "sandboxclaim"]))
        .collect()
}

/// Each named agent's claims are retired by a `kubectl delete sandboxclaim`
/// issued after the `helm upgrade`.
fn assert_retired_after_apply(fixture: &Fixture, agents: &[&str]) {
    let argv = fixture.argv();
    let apply_at = argv
        .iter()
        .position(|call| argv_starts(call, &["helm", "upgrade"]))
        .unwrap_or_else(|| panic!("no helm upgrade: {argv:?}"));
    for agent in agents {
        let claim = format!("{agent}-old-claim");
        let at = argv
            .iter()
            .position(|call| {
                call.iter().map(String::as_str).collect::<Vec<_>>()
                    == [
                        "kubectl",
                        "-n",
                        "ns",
                        "delete",
                        "sandboxclaim",
                        claim.as_str(),
                        "--wait=true",
                        "--ignore-not-found=true",
                    ]
            })
            .unwrap_or_else(|| panic!("{agent}'s claims are not retired: {argv:?}"));
        assert!(
            at > apply_at,
            "{agent} retired before the helm upgrade: {argv:?}"
        );
    }
}

/// After the `helm upgrade`, retirement reads the agent's claims by label and
/// the namespace's pods with no selector at all, since platform-pool pods
/// carry no agent label. No pods read anywhere carries `-l`.
fn assert_retirement_reads_after_apply(fixture: &Fixture, agent: &str) {
    let argv = fixture.argv();
    let apply_at = argv
        .iter()
        .position(|call| argv_starts(call, &["helm", "upgrade"]))
        .unwrap_or_else(|| panic!("no helm upgrade: {argv:?}"));
    let selector = format!("curietech.ai/agent={agent}");
    let claims_read = [
        "kubectl",
        "-n",
        "ns",
        "get",
        "sandboxclaim",
        "-l",
        selector.as_str(),
        "-o",
        "json",
    ];
    let pods_read = ["kubectl", "-n", "ns", "get", "pods", "-o", "json"];
    for expected in [&claims_read[..], &pods_read[..]] {
        let read_at = argv
            .iter()
            .position(|call| call.iter().map(String::as_str).eq(expected.iter().copied()))
            .unwrap_or_else(|| panic!("missing read {expected:?}: {argv:?}"));
        assert!(
            read_at > apply_at,
            "retirement observes post-Apply state: {argv:?}"
        );
    }
    assert!(
        argv.iter()
            .filter(|call| argv_starts(call, &["kubectl", "-n", "ns", "get", "pods"]))
            .all(|call| !call.iter().any(|arg| arg == "-l" || arg.starts_with("-l="))),
        "pods must be read without a label selector: {argv:?}"
    );
}

/// #4332: the agent's two claims resolve to different runner images. The
/// target claim represents work admitted after the post-upgrade drain hook.
#[test]
fn runner_layer_retire_keeps_claims_already_on_the_target_layer() {
    let registry = stock_registry(true);
    let fixture = stock_retirement_fixture();
    fixture.set_retirement_inputs(&serde_json::json!({
        "agents": {"dark-factory": {
            "claims": retirement_claims(&[
                ("dark-factory-old-claim", "old-sandbox"),
                ("dark-factory-target-claim", "target-sandbox"),
            ]),
        }},
        // Namespace-wide, unlabelled. `unrelated-sandbox` runs the old layer
        // but no claim names it, so it must not cause a delete.
        "pods": retirement_pods(&[
            ("old-sandbox", STOCK_OLD),
            ("target-sandbox", stock_new().as_str()),
            ("unrelated-sandbox", STOCK_OLD),
        ]),
    }));
    let output = run_stock(&fixture, "healthy", &registry.base_url, &[]);
    assert!(output.status.success(), "{}", visible(&output));
    let body = json(&output);
    assert_eq!(body["status"], "succeeded", "{body}");
    assert_eq!(body["canary"]["passed"], true, "{body}");
    assert_retired_after_apply(&fixture, &["dark-factory"]);
    let deletes = claim_deletes(&fixture);
    assert_eq!(deletes.len(), 1, "one named delete per agent: {deletes:?}");
    assert!(
        deletes.iter().all(|call| !call
            .iter()
            .any(|arg| arg == "dark-factory-target-claim" || arg == "-l")),
        "target-layer claims must survive every delete: {deletes:?}"
    );
    assert_retirement_reads_after_apply(&fixture, "dark-factory");
}

#[test]
fn runner_layer_retire_runs_no_delete_when_every_claim_is_on_the_target_layer() {
    let registry = stock_registry(true);
    let fixture = stock_retirement_fixture();
    fixture.set_retirement_inputs(&serde_json::json!({
        "agents": {"dark-factory": {
            "claims": retirement_claims(&[("dark-factory-target-claim", "target-sandbox")]),
        }},
        "pods": retirement_pods(&[("target-sandbox", stock_new().as_str())]),
    }));
    let output = run_stock(&fixture, "healthy", &registry.base_url, &[]);
    assert!(output.status.success(), "{}", visible(&output));
    assert_eq!(json(&output)["status"], "succeeded");
    assert!(claim_deletes(&fixture).is_empty(), "{:?}", fixture.argv());
}

#[test]
fn runner_layer_retire_clear_preserves_claims_on_the_platform_template_image() {
    let registry = stock_registry(true);
    let fixture = stock_fixture();
    fixture.set_retained(&serde_json::json!({
        "agentSandbox": {"runnerImages": {"acme-bot": LAYER_BOT}},
        "connectorCaller": {"existingSecret": "acme-caller-pair"},
    }));
    fixture.set_retirement_inputs(&serde_json::json!({
        "agents": {"acme-bot": {
            "claims": retirement_claims(&[
                ("acme-bot-old-claim", "old-sandbox"),
                ("acme-bot-target-claim", "target-sandbox"),
            ]),
        }},
        // The target pod comes from the platform template, which renders no
        // agent label; only a by-name match finds it. `unrelated-sandbox`
        // still runs the owner layer but belongs to no claim.
        "pods": retirement_pods(&[
            ("old-sandbox", LAYER_BOT),
            ("target-sandbox", platform_runner().as_str()),
            ("unrelated-sandbox", LAYER_BOT),
        ]),
    }));
    let output = run_stock(&fixture, "healthy", &registry.base_url, &[]);
    assert!(output.status.success(), "{}", visible(&output));
    assert_eq!(json(&output)["status"], "succeeded");
    assert_retired_after_apply(&fixture, &["acme-bot"]);
    assert_retirement_reads_after_apply(&fixture, "acme-bot");
    let deletes = claim_deletes(&fixture);
    assert_eq!(deletes.len(), 1, "{:?}", fixture.argv());
    assert!(
        deletes[0].iter().any(|arg| arg == "acme-bot-old-claim"),
        "{deletes:?}"
    );
    assert!(
        deletes.iter().all(|call| !call
            .iter()
            .any(|arg| arg == "acme-bot-target-claim" || arg == "-l")),
        "the platform-image claim must survive the clear: {deletes:?}"
    );
}

/// A read or parse failure after Apply preserves the existing best-effort
/// retirement behavior, while the later canary reads healthy templates.
#[test]
fn runner_layer_retire_falls_back_to_agent_wide_delete_when_a_read_fails() {
    let registry = stock_registry(true);
    for (case, inputs) in [
        ("claims read", serde_json::json!({"fail_read": "claims"})),
        ("pods read", serde_json::json!({"fail_read": "pods"})),
        (
            "templates read",
            serde_json::json!({"fail_read": "templates"}),
        ),
        (
            "claims parse",
            serde_json::json!({"agents": {"dark-factory": {"claims": "not JSON"}}}),
        ),
        ("pods parse", serde_json::json!({"pods": "not JSON"})),
        (
            "templates parse",
            serde_json::json!({"templates": "not JSON"}),
        ),
    ] {
        let fixture = stock_retirement_fixture();
        fixture.set_retirement_inputs(&inputs);
        let output = run_stock(&fixture, "healthy", &registry.base_url, &[]);
        assert!(output.status.success(), "{case}: {}", visible(&output));
        let body = json(&output);
        assert_eq!(body["status"], "succeeded", "{case}: {body}");
        assert_eq!(body["canary"]["passed"], true, "{case}: {body}");
        let expected: Vec<String> = [
            "kubectl",
            "-n",
            "ns",
            "delete",
            "sandboxclaim",
            "-l",
            "curietech.ai/agent=dark-factory",
            "--wait=true",
            "--ignore-not-found=true",
        ]
        .iter()
        .map(|arg| (*arg).to_string())
        .collect();
        assert_eq!(
            claim_deletes(&fixture),
            vec![expected.clone()],
            "{case}: {:?}",
            fixture.argv()
        );
        let argv = fixture.argv();
        let apply_at = argv
            .iter()
            .position(|call| argv_starts(call, &["helm", "upgrade"]))
            .unwrap();
        let delete_at = argv.iter().position(|call| call == &expected).unwrap();
        assert!(
            delete_at > apply_at,
            "{case}: fallback must follow Apply: {argv:?}"
        );
    }
}

/// #4332: a failing by-name delete names the command to rerun.
#[test]
fn runner_layer_retire_reports_a_failed_by_name_delete_with_the_command_to_rerun() {
    let registry = stock_registry(true);
    let fixture = stock_retirement_fixture();
    fixture.set_retirement_inputs(&serde_json::json!({"fail_delete": true}));
    let output = run_stock(&fixture, "healthy", &registry.base_url, &[]);
    assert!(!output.status.success(), "{}", visible(&output));
    let body = json(&output);
    assert_eq!(body["status"], "failed", "{body}");
    assert_eq!(body["phase"], "apply", "{body}");
    let rerun = "kubectl -n ns delete sandboxclaim dark-factory-old-claim \
                 --wait=true --ignore-not-found=true";
    let reason = body["fail_forward"]["reason"].as_str().unwrap_or_default();
    assert!(
        reason.contains("retiring its sandboxes failed")
            && reason.contains("sandboxclaims is forbidden")
            && reason.contains(&format!("run `{rerun}`")),
        "{body}"
    );
    let expected: Vec<String> = rerun.split(' ').map(str::to_string).collect();
    assert_eq!(
        claim_deletes(&fixture),
        vec![expected],
        "one by-name delete, no label-wide retry: {:?}",
        fixture.argv()
    );
}

fn stock_retirement_fixture() -> Fixture {
    let fixture = stock_fixture();
    fixture.set_retained(&serde_json::json!({
        "agentSandbox": {"runnerImages": {"dark-factory": STOCK_OLD}},
        "connectorCaller": {"existingSecret": "acme-caller-pair"},
    }));
    fixture
}

fn retirement_claims(items: &[(&str, &str)]) -> Value {
    // The vendored CRD prints .status.sandbox.name as the claim's sandbox
    // (charts/curie/crds/crd-sandboxclaims.yaml), and the worker reads it as
    // the bound pod's name (apps/worker/src/curie_worker/sandbox/k8s.py).
    let items: Vec<Value> = items
        .iter()
        .map(|(name, sandbox)| {
            serde_json::json!({
                "metadata": {"name": name},
                "status": {"sandbox": {"name": sandbox}},
            })
        })
        .collect();
    serde_json::json!({"apiVersion": "v1", "kind": "List", "items": items})
}

fn retirement_pods(items: &[(&str, &str)]) -> Value {
    // Deliberately no `curietech.ai/agent` label: platform-template pods do
    // not render one (charts/curie/templates/agent-sandbox.yaml) and claim
    // labels never reach pods, so retirement must match pods by name only.
    // Kubernetes PodSpec exposes spec.containers[*].name and image:
    // https://kubernetes.io/docs/reference/kubernetes-api/workload-resources/pod-v1/#PodSpec
    let items: Vec<Value> = items
        .iter()
        .map(|(name, image)| {
            serde_json::json!({
                "metadata": {"name": name},
                "spec": {"containers": [
                    {"name": "sidecar", "image": "ghcr.io/acme/acme-helper:0.9.0"},
                    {"name": "runner", "image": image},
                ]},
            })
        })
        .collect();
    serde_json::json!({"apiVersion": "v1", "kind": "List", "items": items})
}

/// #4321 AC1, AC2: a stock binding is rebound in the `-f` document Helm gets
/// to the layer published for `--to`, whose base is the target runner. The
/// owner-built binding is still removed. Both agents' claims are retired after
/// Apply, and the canary reads the rendered templates and passes.
#[test]
fn upgrade_rebinds_a_stock_layer_to_the_published_target_layer_and_retires_its_claims() {
    let registry = stock_registry(true);
    let fixture = stock_fixture();
    let output = run_stock(&fixture, "healthy", &registry.base_url, &[]);
    assert!(output.status.success(), "{}", visible(&output));
    let body = json(&output);
    assert_eq!(body["status"], "succeeded", "{body}");
    assert_eq!(body["canary"]["passed"], true, "{body}");
    assert_eq!(body["known_good_version"], "0.9.0", "{body}");

    let applied = values_doc(&fixture.values(1));
    assert_eq!(
        applied
            .pointer("/agentSandbox/runnerImages/dark-factory")
            .and_then(Value::as_str),
        Some(stock_new().as_str()),
        "the stock agent is rebound to the published 0.9.0 layer: {applied}"
    );
    assert!(
        applied
            .pointer("/agentSandbox/runnerImages/acme-bot")
            .is_none(),
        "the owner-built layer is still removed: {applied}"
    );
    assert_eq!(
        applied
            .pointer("/agentSandbox/connectorSecrets/dark-factory/GITHUB_APP_KEY")
            .and_then(Value::as_str),
        Some("dark-factory-app"),
        "{applied}"
    );
    assert_eq!(fixture.helm_upgrades().len(), 1, "{:?}", fixture.argv());
    assert_retired_after_apply(&fixture, &["acme-bot", "dark-factory"]);

    let argv = fixture.argv();
    let apply_at = argv
        .iter()
        .position(|call| argv_starts(call, &["helm", "upgrade"]))
        .unwrap();
    // Template preparation reads them ahead of Helm too; the canary's read is the last.
    let read_at = argv
        .iter()
        .rposition(|call| argv_starts(call, &["kubectl", "-n", "ns", "get", SANDBOX_TEMPLATES]))
        .unwrap_or_else(|| panic!("the canary must read the SandboxTemplates: {argv:?}"));
    assert!(read_at > apply_at, "{argv:?}");

    let paths: Vec<String> = registry.recorded().into_iter().map(|r| r.path).collect();
    for path in [STOCK_LAYER_PATH, STOCK_BASE_PATH] {
        assert!(
            paths.iter().any(|p| p == path),
            "the registry was asked for {path}: {paths:?}"
        );
    }
    let rebound = plan_line(&body, "runner layers rebound:");
    assert!(
        rebound.contains(&format!("dark-factory={}", stock_new())),
        "{rebound}"
    );
}

/// #4321 AC1-AC2 with @spec CLUSTER-VALUES-FILES c1-c4: the stock binding
/// supplied by an operator file participates in the target rebind, while its
/// unrelated values remain in the one overlay used by admission and Apply.
#[test]
fn operator_file_stock_binding_is_rebound_in_the_admitted_apply_overlay() {
    let helm = Command::new("sh")
        .args(["-c", "command -v helm"])
        .output()
        .unwrap();
    assert!(helm.status.success(), "real Helm required");
    let helm = String::from_utf8(helm.stdout).unwrap();
    let registry = stock_registry(true);
    let retained = serde_json::json!({
        "agentSandbox": {
            "runnerImages": {"acme-bot": LAYER_BOT},
            "connectorSecrets": {"dark-factory": {"GITHUB_APP_KEY": "dark-factory-app"}}
        }
    });
    let fixture = Fixture::new(Some(&retained.to_string()));
    fixture.set_chart_values(&serde_json::json!({
        "agentSandbox": {"runner": {
            "image": "ghcr.io/curie-eng/curie-runner",
            "digest": index_digest(STOCK_BASE_INDEX)
        }}
    }));
    let file = fixture.0.path().join("stock-values.yaml");
    fs::write(
        &file,
        format!(
            "agentSandbox:\n  runnerImages:\n    dark-factory: {STOCK_OLD}\nworker:\n  deliveryBudgetSeconds: 777\n"
        ),
    )
    .unwrap();

    let output = fixture.run_with_env(
        "healthy",
        "0.9.0",
        "charts/curie",
        &["--values-file", file.to_str().unwrap()],
        &[
            ("CURIE_TEST_SRE_BOT_REGISTRY_ENDPOINT", &registry.base_url),
            ("VALUES_FILES_REAL_HELM", helm.trim()),
        ],
    );
    assert!(output.status.success(), "{}", visible(&output));
    let applied = values_doc(&fixture.values(1));
    assert_eq!(
        applied
            .pointer("/agentSandbox/runnerImages/dark-factory")
            .and_then(Value::as_str),
        Some(stock_new().as_str()),
        "the file-provided stock binding is rebound: {applied}"
    );
    assert!(
        applied
            .pointer("/agentSandbox/runnerImages/acme-bot")
            .is_none(),
        "the retained owner-built binding is still cleared: {applied}"
    );
    assert_eq!(
        applied.pointer("/worker/deliveryBudgetSeconds"),
        Some(&serde_json::json!(777)),
        "the unrelated file value survives the rebind: {applied}"
    );
    let schema_values = fixture.captured_paths("schema-values");
    assert_eq!(
        schema_values.len(),
        1,
        "schema admission did not capture exactly one overlay: {schema_values:?}"
    );
    let render_values = fixture.captured_paths("render-values");
    assert_eq!(
        render_values.len(),
        1,
        "timeout admission did not capture exactly one overlay: {render_values:?}"
    );
    for path in schema_values.into_iter().chain(render_values) {
        let admitted: Value = serde_json::from_str(&fs::read_to_string(path).unwrap()).unwrap();
        assert_eq!(
            admitted, applied,
            "admission and Apply used different overlays"
        );
    }
    let rebound = plan_line(&json(&output), "runner layers rebound:");
    assert!(rebound.contains("dark-factory"), "{rebound}");
    assert_retired_after_apply(&fixture, &["acme-bot", "dark-factory"]);
}

/// #4321 AC3: the dry run reads the registry, lists the rebound agent with
/// its digest-pinned image apart from the cleared owner-built agent, prints
/// both retirements, and mutates nothing.
#[test]
fn dry_run_lists_rebound_and_cleared_layers_and_mutates_nothing() {
    let registry = stock_registry(true);
    let fixture = stock_fixture();
    let output = run_stock(&fixture, "healthy", &registry.base_url, &["--dry-run"]);
    assert!(output.status.success(), "{}", visible(&output));
    let body = json(&output);
    let rebound = plan_line(&body, "runner layers rebound:");
    assert!(
        rebound.contains(&format!("dark-factory={STOCK_REPOSITORY}@sha256:")),
        "{rebound}"
    );
    assert!(rebound.contains(&stock_new()), "{rebound}");
    let owner = plan_line(&body, "runner layers:");
    assert!(owner.contains("acme-bot"), "{owner}");
    assert!(!owner.contains("dark-factory"), "{owner}");
    let lines: Vec<&str> = body["plan"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    for agent in ["acme-bot", "dark-factory"] {
        assert!(
            lines.contains(&retirement(agent).as_str()),
            "{agent}: {lines:?}"
        );
    }
    assert!(fixture.helm_upgrades().is_empty(), "{:?}", fixture.argv());
    assert!(
        mutating_calls(&fixture).is_empty(),
        "{:?}",
        mutating_calls(&fixture)
    );
}

/// #4344 AC1, AC2: Validate refuses before release, values, record or claim
/// mutation. Upgrade ownership is acquired and released as for every refusal.
fn assert_stock_layer_refusal_writes_only_ownership(fixture: &Fixture) {
    assert!(fixture.helm_upgrades().is_empty(), "{:?}", fixture.argv());
    let mutations = mutating_calls(fixture);
    assert_eq!(mutations.len(), 2, "{mutations:?}");
    assert!(
        argv_starts(&mutations[0], &["kubectl", "create"]),
        "{mutations:?}"
    );
    assert!(is_checkpoint_patch(&mutations[1]), "{mutations:?}");
    let created = fixture.created();
    assert_eq!(created.len(), 1, "{created:?}");
    assert!(created[0].pointer("/data/record").is_none(), "{created:?}");
    let patches = fixture.patches();
    assert_eq!(patches.len(), 1, "{patches:?}");
    assert!(is_release_patch(&patches[0]), "{patches:?}");
    assert!(!patches.iter().any(is_record_patch), "{patches:?}");
    assert_ownership_released(fixture);
    assert!(
        !fixture.argv().iter().any(|call| {
            call.iter().any(|arg| arg == "delete") && call.iter().any(|arg| arg == "sandboxclaim")
        }),
        "no claims may be retired before Validate: {:?}",
        fixture.argv()
    );
    assert!(
        !fixture.issued(&["kubectl", "get", "deploy", "rel-worker"]),
        "Validate refusal precedes DrainPreflight: {:?}",
        fixture.argv()
    );
}

/// #4344 AC1: a missing stock layer refuses even when --yes approved the plan.
#[test]
fn unpublished_stock_layer_refuses_at_validate_before_mutation() {
    let registry = stock_registry(false);
    let fixture = stock_fixture();
    let output = run_stock(&fixture, "healthy", &registry.base_url, &[]);
    assert!(!output.status.success(), "{}", visible(&output));
    let text = visible(&output);
    assert!(
        text.contains("stock runner layer cannot be rebound for 0.9.0: dark-factory"),
        "{text}"
    );
    assert!(text.contains("is not published"), "{text}");
    assert!(text.contains("--allow-stock-layer-clear"), "{text}");
    assert!(!text.contains("acme-bot ("), "{text}");
    assert_stock_layer_refusal_writes_only_ownership(&fixture);
    assert!(
        registry
            .recorded()
            .iter()
            .any(|request| request.path == STOCK_LAYER_PATH),
        "the layer was looked up"
    );
}

/// #4344 AC2: a connection refusal returns with remediation inside 30 seconds.
#[test]
fn unreachable_registry_refuses_the_stock_layer_before_mutation() {
    let fixture = stock_fixture();
    let started = Instant::now();
    let output = run_stock(&fixture, "healthy", "http://127.0.0.1:1", &[]);
    let elapsed = started.elapsed();
    assert!(!output.status.success(), "{}", visible(&output));
    let text = visible(&output);
    assert!(
        text.contains("stock runner layer cannot be rebound for 0.9.0: dark-factory"),
        "{text}"
    );
    assert!(text.contains("restore read access to ghcr.io"), "{text}");
    assert_stock_layer_refusal_writes_only_ownership(&fixture);
    assert!(
        elapsed < Duration::from_secs(30),
        "a refused registry must not wait out the client timeout: {elapsed:?}"
    );
}

/// #4344 AC3: the refusing dry-run reports its plan and acquires no ownership.
#[test]
fn dry_run_shows_the_stock_layer_refusal() {
    let registry = stock_registry(false);
    let fixture = stock_fixture();
    let output = run_stock(&fixture, "healthy", &registry.base_url, &["--dry-run"]);
    assert!(!output.status.success(), "{}", visible(&output));
    let body = json(&output);
    let refusal = plan_line(
        &body,
        "refusal at validate: stock runner layer cannot be rebound for",
    );
    assert!(refusal.contains("dark-factory"), "{refusal}");
    assert!(refusal.contains("is not published"), "{refusal}");
    assert!(refusal.contains("--allow-stock-layer-clear"), "{refusal}");
    assert!(mutating_calls(&fixture).is_empty(), "{:?}", fixture.argv());
    assert!(fixture.created().is_empty(), "{:?}", fixture.created());
    assert!(fixture.patches().is_empty(), "{:?}", fixture.patches());
    assert!(
        !fixture
            .argv()
            .iter()
            .any(|call| call.iter().any(|arg| arg == "sandboxclaim")),
        "{:?}",
        fixture.argv()
    );
}

#[test]
fn observed_target_runner_unknown_or_mismatched_still_refuses() {
    let registry = stock_registry(true);
    for (target, reason) in [
        (None, "target runner is unknown"),
        (Some("sha256:aaaa"), "built on"),
    ] {
        for dry_run in [false, true] {
            let fixture = stock_fixture();
            fixture.set_chart_values(&match target {
                None => serde_json::json!({}),
                Some(digest) => serde_json::json!({"agentSandbox": {"runner": {
                    "image": "ghcr.io/curie-eng/curie-runner", "digest": digest
                }}}),
            });
            let extra = if dry_run { &["--dry-run"][..] } else { &[] };
            let output = run_stock(&fixture, "healthy", &registry.base_url, extra);
            assert!(!output.status.success(), "{}", visible(&output));
            let text = visible(&output);
            for detail in [
                "stock runner layer cannot be rebound",
                reason,
                "--allow-stock-layer-clear",
            ] {
                assert!(text.contains(detail), "{text}");
            }
            assert!(!text.contains("conditional rebind"), "{text}");
            assert!(fixture.issued(&["helm", "show", "values"]));
            if dry_run {
                assert!(mutating_calls(&fixture).is_empty(), "{:?}", fixture.argv());
            } else {
                assert_stock_layer_refusal_writes_only_ownership(&fixture);
            }
        }
    }
}

/// #4344 AC4: explicit consent retains the old clearing behavior for both
/// unpublished layers and an unreachable registry, including the canary.
#[test]
fn allow_stock_layer_clear_clears_the_unbindable_stock_layer() {
    let registry = stock_registry(false);
    for (endpoint, reason) in [
        (registry.base_url.as_str(), "not published"),
        ("http://127.0.0.1:1", "registry"),
    ] {
        let fixture = stock_fixture();
        let output = run_stock(
            &fixture,
            "healthy",
            endpoint,
            &["--allow-stock-layer-clear"],
        );
        assert!(output.status.success(), "{}", visible(&output));
        let body = json(&output);
        assert_eq!(body["status"], "succeeded", "{body}");
        assert_eq!(body["canary"]["passed"], true, "{body}");
        assert_eq!(body["known_good_version"], "0.9.0", "{body}");
        let applied = values_doc(&fixture.values(1));
        assert!(
            applied
                .pointer("/agentSandbox/runnerImages/dark-factory")
                .is_none(),
            "{applied}"
        );
        assert_retired_after_apply(&fixture, &["acme-bot", "dark-factory"]);
        let stock = plan_line(&body, "stock runner layers:");
        assert!(stock.contains("dark-factory"), "{stock}");
        assert!(stock.contains(reason), "{stock}");
        assert!(
            stock.contains(&format!(
                "curie cluster factory --namespace ns --release rel --runner-image \
                 dark-factory={STOCK_REPOSITORY}@sha256:<digest>"
            )),
            "{stock}"
        );
        assert!(
            stock.contains("curie example dark-factory render"),
            "{stock}"
        );
        assert!(!stock.contains("curie build --plugin-dir"), "{stock}");
        assert!(!stock.contains("acme-bot"), "{stock}");
        let owner = plan_line(&body, "runner layers:");
        assert!(!owner.contains("dark-factory"), "{owner}");
    }
}

/// #4321 AC6: Helm accepts the rebind, but the rendered per-agent template
/// still runs the platform runner. The canary reads it, fails, and the run
/// does not commit known-good.
#[test]
fn canary_fails_when_a_rebound_template_drops_its_layer() {
    let registry = stock_registry(true);
    let fixture = stock_fixture();
    let output = run_stock(&fixture, "stock-layer-dropped", &registry.base_url, &[]);
    let body = json(&output);
    assert_eq!(fixture.helm_upgrades().len(), 1, "{:?}", fixture.argv());
    assert_eq!(
        values_doc(&fixture.values(1))
            .pointer("/agentSandbox/runnerImages/dark-factory")
            .and_then(Value::as_str),
        Some(stock_new().as_str()),
        "Helm was handed the rebind; only the template drops it"
    );
    assert_eq!(body["convergence"]["exact"], true, "{body}");
    assert_eq!(body["canary"]["passed"], false, "{body}");
    assert_eq!(body["status"], "failed", "{body}");
    assert_eq!(body["phase"], "canary", "{body}");
    assert_ne!(body["known_good_version"], "0.9.0", "{body}");
    let reason = body["fail_forward"]["reason"].as_str().unwrap_or("");
    assert!(reason.contains("dark-factory"), "{body}");
    assert!(reason.contains(&stock_new()), "the planned image: {body}");
    assert!(
        reason.contains(&platform_runner()),
        "the rendered image: {body}"
    );
    let record = fixture.last_record();
    assert!(
        !record["completed"]
            .as_array()
            .is_some_and(|done| done.iter().any(|phase| phase == "commit")),
        "Commit must not run after a failed canary: {record}"
    );
}

/// #3849: a Helm upgrade that exits before a revision still stores a failed
/// apply checkpoint and releases ownership. The previous known-good version stays.
#[test]
fn helm_upgrade_failure_is_a_terminal_checkpoint_and_releases_ownership() {
    let fixture = Fixture::new(None);
    let output = fixture.local("helm-upgrade-fails");
    assert_eq!(
        output.status.code(),
        Some(1),
        "a failed apply must exit 1: {}",
        visible(&output)
    );
    let body = json(&output);
    assert_eq!(body["status"], "failed", "{body}");
    assert_eq!(body["phase"], "apply", "{body}");
    assert_eq!(body["previous_serving"], true, "{body}");
    assert_eq!(body["known_good_version"], "0.8.6", "{body}");
    assert!(
        body["fail_forward"]["reason"]
            .as_str()
            .unwrap_or("")
            .contains("<nil>"),
        "{body}"
    );
    let record = fixture.last_record();
    assert_eq!(record["status"], "failed", "{record}");
    assert_eq!(record["failed_phase"], "apply", "{record}");
    assert!(
        record["completed"]
            .as_array()
            .unwrap()
            .iter()
            .any(|phase| phase == "migrate"),
        "{record}"
    );
    let annotations = &fixture.config_map_state()["metadata"]["annotations"];
    assert!(
        annotations.get(HOLDER_ANNOTATION).is_none(),
        "ownership holder must be released: {annotations}"
    );
    assert!(
        annotations.get(ACTION_ANNOTATION).is_none(),
        "ownership action must be released: {annotations}"
    );
}

fn deployment_images_observed_around_apply(fixture: &Fixture) {
    let argv = fixture.argv();
    let apply = argv
        .iter()
        .position(|call| {
            call.first().map(String::as_str) == Some("helm")
                && call.get(1).map(String::as_str) == Some("upgrade")
        })
        .expect("Helm apply must have been attempted");
    for component in ["api", "worker", "ui"] {
        let name = format!("rel-curie-{component}");
        let reads: Vec<_> = argv
            .iter()
            .enumerate()
            .filter(|(_, call)| {
                call.iter().map(String::as_str).eq([
                    "kubectl",
                    "get",
                    "deployment",
                    name.as_str(),
                    "-n",
                    "ns",
                    "-o",
                    "json",
                ])
            })
            .map(|(index, _)| index)
            .collect();
        assert!(
            reads.iter().any(|index| *index < apply) && reads.iter().any(|index| *index > apply),
            "{name} must be observed before and after Helm apply: {argv:?}"
        );
    }
}

/// #4462: failed post-upgrade hooks can leave Helm's prior deployed revision
/// in history while only the api Deployment has moved to the target image.
#[test]
fn upgrade_failed_after_apply_reports_previous_not_serving() {
    let scenario = "apply-post-hook-fails-images-changed";
    let fixture = Fixture::new(None);
    let output = fixture.local(scenario);
    assert_eq!(output.status.code(), Some(1), "{}", visible(&output));
    let body = json(&output);
    assert_eq!(body["status"], "failed", "{body}");
    assert_eq!(body["phase"], "apply", "{body}");
    assert_eq!(body["previous_serving"], false, "{body}");
    assert_eq!(body["known_good_version"], "0.8.6", "{body}");
    let reason = body["fail_forward"]["reason"].as_str().unwrap();
    assert!(reason.contains("target manifests are applied"), "{reason}");
    assert!(reason.contains("upgrade failed after apply"), "{reason}");
    assert!(
        reason.contains("Error: post-upgrade hooks failed: job rel-curie-extra-hook failed"),
        "the first Helm error line must survive: {reason}"
    );
    assert!(
        !reason.contains("hook failure detail"),
        "the fail-forward reason must quote only the first error line: {reason}"
    );
    let command = body["fail_forward"]["command"].as_str().unwrap();
    assert!(command.contains("cluster upgrade"), "{command}");
    assert!(!command.contains("rollback"), "{command}");
    deployment_images_observed_around_apply(&fixture);

    let human = Fixture::new(None).local_human(scenario);
    assert_eq!(human.status.code(), Some(1), "{}", visible(&human));
    assert!(
        visible(&human).contains("previous version is not serving"),
        "{}",
        visible(&human)
    );
}

/// #4462: a pre-upgrade hook refusal leaves every Deployment image unchanged.
#[test]
fn upgrade_failed_before_apply_keeps_previous_serving() {
    let scenario = "apply-pre-hook-fails-images-unchanged";
    let fixture = Fixture::new(None);
    let output = fixture.local(scenario);
    assert_eq!(output.status.code(), Some(1), "{}", visible(&output));
    let body = json(&output);
    assert_eq!(body["status"], "failed", "{body}");
    assert_eq!(body["phase"], "apply", "{body}");
    assert_eq!(body["previous_serving"], true, "{body}");
    assert_eq!(body["known_good_version"], "0.8.6", "{body}");
    let reason = body["fail_forward"]["reason"].as_str().unwrap();
    assert!(reason.contains("pre-upgrade hooks failed"), "{reason}");
    assert!(!reason.contains("target manifests are applied"), "{reason}");
    assert!(!reason.contains("upgrade failed after apply"), "{reason}");
    assert!(
        body["fail_forward"]["command"]
            .as_str()
            .unwrap()
            .contains("cluster rollback"),
        "{body}"
    );
    deployment_images_observed_around_apply(&fixture);

    let human = Fixture::new(None).local_human(scenario);
    assert_eq!(human.status.code(), Some(1), "{}", visible(&human));
    assert!(
        !visible(&human).contains("previous version is not serving"),
        "{}",
        visible(&human)
    );
}

/// #4462: unchanged readable images cannot prove serving when the ui
/// Deployment becomes unreadable after the failed apply.
#[test]
fn upgrade_failed_with_unreadable_deployment_reports_previous_not_serving() {
    let scenario = "apply-post-hook-fails-deployment-unreadable";
    let fixture = Fixture::new(None);
    let output = fixture.local(scenario);
    assert_eq!(output.status.code(), Some(1), "{}", visible(&output));
    let body = json(&output);
    assert_eq!(body["status"], "failed", "{body}");
    assert_eq!(body["phase"], "apply", "{body}");
    assert_eq!(body["previous_serving"], false, "{body}");
    assert_eq!(body["known_good_version"], "0.8.6", "{body}");
    let reason = body["fail_forward"]["reason"].as_str().unwrap();
    assert!(reason.contains("target manifests are applied"), "{reason}");
    assert!(reason.contains("upgrade failed after apply"), "{reason}");
    assert!(reason.contains("post-upgrade hooks failed"), "{reason}");
    deployment_images_observed_around_apply(&fixture);

    let human = Fixture::new(None).local_human(scenario);
    assert_eq!(human.status.code(), Some(1), "{}", visible(&human));
    assert!(
        visible(&human).contains("previous version is not serving"),
        "{}",
        visible(&human)
    );
}

/// #4462 Decision 2 counts any unreadable Deployment after failure as changed,
/// including NotFound for a ui Deployment that was also absent before apply.
#[test]
fn upgrade_failed_with_already_absent_deployment_reports_previous_not_serving() {
    let scenario = "apply-pre-hook-fails-ui-absent";
    let fixture = Fixture::new(None);
    let output = fixture.local(scenario);
    assert_eq!(output.status.code(), Some(1), "{}", visible(&output));
    let body = json(&output);
    assert_eq!(body["status"], "failed", "{body}");
    assert_eq!(body["phase"], "apply", "{body}");
    assert_eq!(body["previous_serving"], false, "{body}");
    assert_eq!(body["known_good_version"], "0.8.6", "{body}");
    assert!(
        body["fail_forward"]["reason"]
            .as_str()
            .unwrap()
            .contains("pre-upgrade hooks failed"),
        "{body}"
    );
    deployment_images_observed_around_apply(&fixture);

    let human = Fixture::new(None).local_human(scenario);
    assert_eq!(human.status.code(), Some(1), "{}", visible(&human));
    assert!(
        visible(&human).contains("previous version is not serving"),
        "{}",
        visible(&human)
    );
}

/// #3849: after a failed apply, previous_serving follows the revision Helm
/// still marks deployed, not the version cached before Helm ran.
#[test]
fn failed_apply_reports_the_revision_helm_still_has_deployed() {
    let previous = Fixture::new(None);
    let output = previous.local("upgrade-fails-previous-deployed");
    assert!(!output.status.success(), "{}", visible(&output));
    let body = json(&output);
    assert_eq!(body["status"], "failed", "{body}");
    assert_eq!(body["phase"], "apply", "{body}");
    assert_eq!(body["previous_serving"], true, "{body}");
    assert_eq!(body["known_good_version"], "0.8.6", "{body}");
    assert!(
        body["fail_forward"]["command"]
            .as_str()
            .unwrap_or("")
            .contains("cluster rollback"),
        "{body}"
    );

    let moved = Fixture::new(None);
    let output = moved.local("upgrade-fails-target-deployed");
    assert!(!output.status.success(), "{}", visible(&output));
    let body = json(&output);
    assert_eq!(body["previous_serving"], false, "{body}");
    assert_eq!(body["known_good_version"], "0.8.6", "{body}");
    assert!(
        body["fail_forward"]["command"]
            .as_str()
            .unwrap_or("")
            .contains("cluster upgrade"),
        "{body}"
    );
    assert!(
        !body["fail_forward"]["command"]
            .as_str()
            .unwrap_or("")
            .contains("rollback"),
        "{body}"
    );
}

/// #2588 -- the same pending contract proceeds once `--forward-only` is set.
/// Clap does not accept the flag on `cluster upgrade` yet, so this fails today.
#[test]
fn forward_only_allows_pending_contract_to_reach_helm_upgrade() {
    let fixture = Fixture::new(None);
    let output = fixture.run_with(
        "schema-contract",
        "0.9.0",
        "charts/curie",
        &["--forward-only"],
    );
    assert_eq!(
        fixture.helm_upgrades().len(),
        1,
        "--forward-only must reach helm upgrade: {:?} / {}",
        fixture.argv(),
        stderr(&output)
    );
    assert!(
        overlay_sets_forward_only(&fixture),
        "Apply overlay must carry api.migrate.forwardOnly: {:?} / {}",
        fixture.helm_upgrades(),
        fs::read_to_string(fixture.0.path().join("values-1.yaml")).unwrap_or_default()
    );
}

/// #2588 -- already at head is the positive control: helm upgrade without the
/// flag. LiveHost currently ignores schema, so this may already pass.
#[test]
fn compatible_already_at_head_reaches_helm_upgrade_without_forward_only() {
    let fixture = Fixture::new(None);
    let output = fixture.local("schema-compatible");
    assert_eq!(
        fixture.helm_upgrades().len(),
        1,
        "compatible already-at-head must still upgrade the chart: {:?} / {}",
        fixture.argv(),
        stderr(&output)
    );
    assert!(
        !fixture
            .argv()
            .iter()
            .any(|call| call.iter().any(|arg| arg == "--forward-only")),
        "the compatible path must not pass --forward-only: {:?}",
        fixture.argv()
    );
}

/// #2588 -- a v0.8.x install has no schema-compat ConfigMap. Source window
/// comes from the catalog; target window from `helm template --show-only`.
#[test]
fn v08x_source_window_comes_from_catalog_not_configmap() {
    let fixture = Fixture::new(None);
    let output = fixture.local("schema-compatible");
    assert_eq!(
        fixture.helm_upgrades().len(),
        1,
        "compatible v0.8.6 source must still upgrade: {:?} / {}",
        fixture.argv(),
        stderr(&output)
    );
    assert!(
        fixture.argv().iter().any(|call| is_alembic_current(call)),
        "live revision must be read with kubectl exec alembic current: {:?}",
        fixture.argv()
    );
    assert!(
        fixture
            .argv()
            .iter()
            .any(|call| is_schema_compat_template(call)),
        "target window must come from helm template --show-only templates/schema-compat.yaml: {:?}",
        fixture.argv()
    );
    assert!(
        !fixture
            .argv()
            .iter()
            .any(|call| is_schema_compat_configmap_get(call)),
        "v0.8.x source window must not be read from a schema-compat ConfigMap: {:?}",
        fixture.argv()
    );
}

/// #2588 -- an existing release whose alembic probe fails is not an empty-DB
/// install. Current LiveHost never execs, so the upgrade still succeeds today.
#[test]
fn unreadable_live_revision_on_existing_release_refuses_empty_db_shortcut() {
    let fixture = Fixture::new(None);
    let output = fixture.local("schema-probe-fails");
    assert!(
        !output.status.success(),
        "a failed alembic probe on an existing release must refuse: {} / {}",
        stdout(&output),
        stderr(&output)
    );
    assert!(
        fixture.helm_upgrades().is_empty(),
        "an unreadable live revision must not mutate: {:?}",
        fixture.argv()
    );
}

/// #2590 -- LiveHost env hooks refuse soak identities before helm mutates.
#[test]
fn fail_at_apply_against_soak_namespace_is_refused_without_helm() {
    let fixture = Fixture::new(None);
    let mut command = Command::new(env!("CARGO_BIN_EXE_curie"));
    let output = command
        .args([
            "--json",
            "cluster",
            "upgrade",
            "--to",
            "0.9.0",
            "--namespace",
            "curie",
            "--release",
            "t2590",
            "--chart",
            "charts/curie",
            "--yes",
        ])
        .current_dir(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .parent()
                .unwrap(),
        )
        .env(
            "PATH",
            crate::support::executable::isolated_fixture_path(fixture.0.path()),
        )
        .env("KUBECONFIG", fixture.0.path().join("kubeconfig"))
        .env("UPGRADE_DRIVER_ROOT", fixture.0.path())
        .env("UPGRADE_DRIVER_SCENARIO", "happy")
        .env("CURIE_UPGRADE_TEST_FAIL_AT", "apply")
        .output()
        .expect("run soak FAIL_AT");
    assert!(
        !output.status.success(),
        "soak FAIL_AT must exit nonzero: {} / {}",
        stdout(&output),
        stderr(&output)
    );
    let text = visible(&output);
    assert!(
        text.contains("soak") && text.contains("CURIE_UPGRADE_TEST_FAIL_AT"),
        "refusal must name the soak hook: {text}"
    );
    assert!(
        fixture.helm_upgrades().is_empty(),
        "soak FAIL_AT must not call helm upgrade: {:?}",
        fixture.argv()
    );
}

#[test]
fn fail_at_plan_on_owned_namespace_fails_before_helm() {
    let fixture = Fixture::new(None);
    let output = fixture.run_with_env(
        "healthy",
        "0.9.0",
        "charts/curie",
        &[],
        &[("CURIE_UPGRADE_TEST_FAIL_AT", "plan")],
    );
    assert_eq!(output.status.code(), Some(1), "{}", visible(&output));
    let payload = json(&output);
    assert_eq!(
        payload["status"],
        "failed",
        "owned FAIL_AT=plan must be structured failed: {} / {}",
        stdout(&output),
        stderr(&output)
    );
    assert_eq!(payload["phase"], "plan", "{payload}");
    assert!(
        fixture.helm_upgrades().is_empty(),
        "owned FAIL_AT=plan must not call helm upgrade: {:?}",
        fixture.argv()
    );
}

// T#2741 -- boolean-shaped string scalars must survive the retained-values
// round trip.
//
// Mechanism: Helm parses values with Go's go-yaml, which is YAML **1.1**, where
// the bare tokens `off`/`on`/`yes`/`no`/`y`/`n`/`true`/`false` are booleans.
// `serde_norway` emits YAML **1.2**, where only `true`/`false` are, so it writes
// the JSON string "off" as the bare scalar `off`. Helm then reads a BOOLEAN
// false. An install carrying `security.gvisor.mode: "off"` silently flips on
// upgrade and the absent `gvisor` RuntimeClass becomes required.
//
// The assertion therefore has to be made on the emitted BYTES with YAML 1.1
// eyes: re-parsing with `serde_norway` (YAML 1.2) would hand the string back and
// prove nothing.

/// The YAML 1.1 boolean tokens that YAML 1.2 does NOT share. `true`/`false` are
/// deliberately absent: both versions read them as booleans, so a bare `true` is
/// a correct emission for a genuine boolean, not a leak. Helm's go-yaml also
/// accepts the capitalised and all-caps spellings, which `to_lowercase` folds in.
const YAML11_ONLY_BOOLEAN_WORDS: [&str; 6] = ["y", "yes", "n", "no", "on", "off"];

/// The retained overlay used by every #2741 test: one boolean-shaped string at
/// each of three nesting depths, so a fix that only special-cases the known
/// gvisor key does not pass.
fn boolean_shaped_retained() -> String {
    serde_json::json!({
        "config": {"schemaVersion": "0.8.4"},
        "security": {"gvisor": {"mode": "off"}},
        "api": {"logStructured": "yes"},
        "uiFlag": "n",
    })
    .to_string()
}

/// Lines of a block-style YAML document whose scalar value is an UNQUOTED YAML
/// 1.1 boolean token. Non-empty means Helm would read a boolean where the
/// operator wrote a string.
///
/// Block style only, which is what `serde_norway::to_string` emits; a flow-style
/// emitter would need this widened rather than weakened.
fn unquoted_yaml11_booleans(raw: &str) -> Vec<String> {
    raw.lines()
        .filter(|line| {
            let Some((key, value)) = line.split_once(": ") else {
                return false;
            };
            if key.trim_start().starts_with('#') {
                return false;
            }
            let value = value.trim();
            YAML11_ONLY_BOOLEAN_WORDS.contains(&value.to_lowercase().as_str())
        })
        .map(|line| line.trim().to_string())
        .collect()
}

/// #2741 -- the ordinary retained-values path. `retained_overlay()` re-serializes
/// with `serde_norway::to_string` (YAML 1.2), so the strings "off", "yes" and "n"
/// reach Helm's YAML 1.1 parser as bare booleans.
#[test]
fn boolean_shaped_retained_strings_stay_strings_in_the_apply_overlay() {
    let fixture = Fixture::new(Some(&boolean_shaped_retained()));
    let output = fixture.local("healthy");
    assert_eq!(
        fixture.helm_upgrades().len(),
        1,
        "nothing was applied: {:?} / {}",
        fixture.argv(),
        stderr(&output)
    );
    let raw = fixture.values(1);
    assert!(
        unquoted_yaml11_booleans(&raw).is_empty(),
        "Helm parses YAML 1.1, so these bare scalars become booleans: {:?}\n{raw}",
        unquoted_yaml11_booleans(&raw)
    );
    let values = values_doc(&raw);
    for (pointer, expected) in [
        ("/security/gvisor/mode", "off"),
        ("/api/logStructured", "yes"),
        ("/uiFlag", "n"),
    ] {
        assert_eq!(
            values.pointer(pointer),
            Some(&Value::String(expected.into())),
            "{pointer} must still be the string {expected:?}: {raw}"
        );
    }
}

/// #2741 -- the `--forward-only` path re-serializes through a SECOND
/// `serde_norway::to_string` site (`merge_forward_only()`), so it needs its own
/// coverage. The paired assertion is the control: a genuine boolean
/// (`api.migrate.forwardOnly`) must stay a boolean, so the fix cannot be
/// "quote everything".
#[test]
fn forward_only_overlay_preserves_boolean_shaped_strings_and_real_booleans() {
    let fixture = Fixture::new(Some(&boolean_shaped_retained()));
    let output = fixture.run_with(
        "schema-contract",
        "0.9.0",
        "charts/curie",
        &["--forward-only"],
    );
    assert_eq!(
        fixture.helm_upgrades().len(),
        1,
        "--forward-only must reach helm upgrade: {:?} / {}",
        fixture.argv(),
        stderr(&output)
    );
    let raw = fixture.values(1);
    assert!(
        unquoted_yaml11_booleans(&raw).is_empty(),
        "forward-only overlay leaks YAML 1.1 booleans: {:?}\n{raw}",
        unquoted_yaml11_booleans(&raw)
    );
    let values = values_doc(&raw);
    assert_eq!(
        values.pointer("/security/gvisor/mode"),
        Some(&Value::String("off".into())),
        "the forward-only path must keep the string \"off\": {raw}"
    );
    assert_eq!(
        values.pointer("/api/migrate/forwardOnly"),
        Some(&Value::Bool(true)),
        "a real boolean must stay a boolean, not be stringified: {raw}"
    );
}

/// #2741 -- the negative control. Quoting is not allowed to be blanket: genuine
/// booleans, integers and nulls in the retained values must reach Helm with
/// their own YAML 1.2/1.1-agreeing types.
#[test]
fn genuine_scalar_types_are_not_coerced_to_strings() {
    let retained = serde_json::json!({
        "config": {"schemaVersion": "0.8.4"},
        "ui": {"deploy": false},
        "worker": {"runnerTotalTimeoutSeconds": 120, "replicas": 3},
        "api": {"nodeSelector": null},
    })
    .to_string();
    let fixture = Fixture::new(Some(&retained));
    let output = fixture.local("healthy");
    assert_eq!(
        fixture.helm_upgrades().len(),
        1,
        "nothing was applied: {:?} / {}",
        fixture.argv(),
        stderr(&output)
    );
    let raw = fixture.values(1);
    let values = values_doc(&raw);
    assert_eq!(
        values.pointer("/ui/deploy"),
        Some(&Value::Bool(false)),
        "a genuine boolean must not become a string: {raw}"
    );
    assert_eq!(
        values.pointer("/worker/runnerTotalTimeoutSeconds"),
        Some(&serde_json::json!(120)),
        "a genuine integer must not become a string: {raw}"
    );
    assert_eq!(
        values.pointer("/worker/replicas"),
        Some(&serde_json::json!(3)),
        "a genuine integer must not become a string: {raw}"
    );
    assert_eq!(
        values.pointer("/api/nodeSelector"),
        Some(&Value::Null),
        "a genuine null must not become a string: {raw}"
    );
}

fn retained_dotted_maps_and_scalars() -> String {
    serde_json::json!({
        "config": {"schemaVersion": "0.8.4"},
        "security": {
            "otelCollectorNetworkPolicy": {
                "metricsIngress": [{
                    "namespaceSelector": {
                        "matchLabels": {
                            "kubernetes.io/metadata.name": "observability"
                        }
                    },
                    "podSelector": {
                        "matchLabels": {
                            "app.kubernetes.io/name": "prometheus"
                        }
                    }
                }]
            }
        },
        "independentLabels": {
            "app.kubernetes.io/name": "retained",
            "example.com/tier": "metrics"
        },
        "ordinary": {
            "mode": "off",
            "affirmative": "yes",
            "short": "n",
            "numeric": "00123",
            "enabled": true,
            "replicas": 3
        }
    })
    .to_string()
}

fn assert_retained_dotted_maps_and_scalars(values: &Value) {
    let expected = serde_json::json!({
        "metricsIngress": [{
            "namespaceSelector": {
                "matchLabels": {
                    "kubernetes.io/metadata.name": "observability"
                }
            },
            "podSelector": {
                "matchLabels": {
                    "app.kubernetes.io/name": "prometheus"
                }
            }
        }],
        "independentLabels": {
            "app.kubernetes.io/name": "retained",
            "example.com/tier": "metrics"
        },
        "ordinary": {
            "mode": "off",
            "affirmative": "yes",
            "short": "n",
            "numeric": "00123",
            "enabled": true,
            "replicas": 3
        }
    });
    assert_eq!(
        values.pointer("/security/otelCollectorNetworkPolicy/metricsIngress"),
        expected.pointer("/metricsIngress"),
        "nested array label maps changed: {values}"
    );
    assert_eq!(
        values.pointer("/independentLabels"),
        expected.pointer("/independentLabels"),
        "independent dotted label map changed: {values}"
    );
    assert_eq!(
        values.pointer("/ordinary"),
        expected.pointer("/ordinary"),
        "ordinary scalar types changed: {values}"
    );
}

#[test]
fn retained_dotted_maps_and_scalars_stay_exact_in_normal_upgrade_json() {
    let fixture = Fixture::new(Some(&retained_dotted_maps_and_scalars()));
    let output = fixture.local("healthy");
    assert_eq!(
        fixture.helm_upgrades().len(),
        1,
        "normal upgrade did not reach Helm: {:?} / {}",
        fixture.argv(),
        stderr(&output)
    );
    let raw = fixture.values(1);
    let values: Value = serde_json::from_str(&raw)
        .unwrap_or_else(|error| panic!("normal retained overlay is not JSON ({error}): {raw}"));
    assert_retained_dotted_maps_and_scalars(&values);
}

#[test]
fn retained_dotted_maps_and_scalars_stay_exact_in_forward_only_upgrade_json() {
    let fixture = Fixture::new(Some(&retained_dotted_maps_and_scalars()));
    let output = fixture.run_with(
        "schema-contract",
        "0.9.0",
        "charts/curie",
        &["--forward-only"],
    );
    assert_eq!(
        fixture.helm_upgrades().len(),
        1,
        "forward only upgrade did not reach Helm: {:?} / {}",
        fixture.argv(),
        stderr(&output)
    );
    let raw = fixture.values(1);
    let values: Value = serde_json::from_str(&raw).unwrap_or_else(|error| {
        panic!("forward only retained overlay is not JSON ({error}): {raw}")
    });
    assert_retained_dotted_maps_and_scalars(&values);
    assert_eq!(
        values.pointer("/api/migrate/forwardOnly"),
        Some(&Value::Bool(true)),
        "forward only control must stay a boolean: {values}"
    );
}

/// Every call that writes: Helm apply or rollback, and any kubectl create,
/// patch, apply, replace or delete.
fn mutating_calls(fixture: &Fixture) -> Vec<Vec<String>> {
    fixture
        .argv()
        .into_iter()
        .filter(|call| {
            match (
                call.first().map(String::as_str),
                call.get(1).map(String::as_str),
            ) {
                (Some("helm"), Some(verb)) => {
                    matches!(verb, "upgrade" | "install" | "rollback" | "uninstall")
                }
                (Some("kubectl"), Some(verb)) => {
                    matches!(verb, "create" | "patch" | "apply" | "replace" | "delete")
                }
                _ => false,
            }
        })
        .collect()
}

/// #2862: a dry run that ends in a Validate refusal exits with the same
/// nonzero class as the identical real run, and issues no mutating call.
/// Covers the chart identity refusal and the schema graph refusal.
#[test]
fn dry_run_refusal_exits_like_the_real_run_without_mutating() {
    for (scenario, needle) in [
        ("local-chart-mismatch", "declares version"),
        ("schema-incompatible", "refusal at validate"),
    ] {
        let dry = Fixture::new(None);
        let output = dry.run_with(scenario, "0.9.0", "charts/curie", &["--dry-run"]);
        assert!(
            !output.status.success(),
            "{scenario}: a refusing dry run must exit nonzero: {}",
            visible(&output)
        );
        assert!(
            visible(&output).contains(needle),
            "{scenario}: the refusal must stay visible: {}",
            visible(&output)
        );
        assert!(
            mutating_calls(&dry).is_empty(),
            "{scenario}: a dry run must not mutate: {:?}",
            dry.argv()
        );

        let real = Fixture::new(None);
        let real_output = real.run(scenario, "0.9.0", "charts/curie");
        assert!(
            !real_output.status.success(),
            "{scenario}: real run refuses"
        );
        assert_eq!(
            output.status.code(),
            real_output.status.code(),
            "{scenario}: dry run and real run must share an exit class"
        );
        assert!(real.helm_upgrades().is_empty(), "{scenario}");
    }
}

/// #2862 negative control: a plan with no refusal still succeeds and still
/// mutates nothing.
#[test]
fn valid_dry_run_succeeds_without_mutating() {
    let fixture = Fixture::new(None);
    let output = fixture.run_with("schema-compatible", "0.9.0", "charts/curie", &["--dry-run"]);
    assert!(output.status.success(), "{}", visible(&output));
    assert!(!visible(&output).contains("refusal at validate"));
    assert!(mutating_calls(&fixture).is_empty(), "{:?}", fixture.argv());
}

/// #2863: the apply line a dry run prints is the argv the real run executes,
/// with only an existing release's retained values tempfile path replaced by
/// a placeholder. An absent release has no retained overlay to pass with -f.
/// The overlay's contents never reach the plan.
#[test]
fn printed_apply_line_matches_executed_helm_argv() {
    let overlay = r#"{"worker":{"replicas":2},"marker":"overlay-value-must-not-print"}"#;
    for (scenario, install) in [("schema-compatible", false), ("fresh-install", true)] {
        let retained = (!install).then_some(overlay);
        let dry = Fixture::new(retained);
        let output = dry.run_with(scenario, "0.9.0", "charts/curie", &["--dry-run"]);
        assert!(output.status.success(), "{scenario}: {}", visible(&output));
        assert!(
            !visible(&output).contains("overlay-value-must-not-print"),
            "{scenario}: values contents must not be printed: {}",
            visible(&output)
        );
        let printed: Vec<String> = json(&output)["plan"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .find(|line| line.starts_with("helm upgrade "))
            .unwrap_or_else(|| panic!("{scenario}: no apply line: {}", visible(&output)))
            .split(' ')
            .map(str::to_owned)
            .collect();

        let real = Fixture::new(retained);
        let real_output = real.run(scenario, "0.9.0", "charts/curie");
        let upgrades = real.helm_upgrades();
        assert_eq!(upgrades.len(), 1, "{scenario}: {}", visible(&real_output));
        let mut executed = upgrades[0].clone();
        let values_at = executed.iter().position(|arg| arg == "-f");
        if install {
            assert!(
                values_at.is_none(),
                "an absent release has no retained values: {executed:?}"
            );
            assert!(
                real.captured_paths("values").is_empty(),
                "first install must not invent a retained overlay"
            );
        } else {
            let values_at = values_at
                .unwrap_or_else(|| panic!("{scenario}: apply passed no values: {executed:?}"));
            executed[values_at + 1] = "<retained-values>".into();
        }

        assert_eq!(
            printed, executed,
            "{scenario}: printed plan drifted from apply"
        );
        assert_eq!(
            printed.iter().any(|arg| arg == "--install"),
            install,
            "{scenario}: --install only for a first install: {printed:?}"
        );
    }
}

#[test]
fn operator_files_override_retained_values_in_admission_and_apply() {
    // @spec CLUSTER-VALUES-FILES c1-c4
    let helm = Command::new("sh")
        .args(["-c", "command -v helm"])
        .output()
        .unwrap();
    assert!(helm.status.success(), "real Helm required");
    let helm = String::from_utf8(helm.stdout).unwrap();
    for reverse in [false, true] {
        let fixture = Fixture::new(Some(
            r#"{"worker":{"deliveryBudgetSeconds":600,"extraEnv":[{"name":"OLD","value":"old"}]}}"#,
        ));
        let first = fixture.0.path().join("first.yaml");
        let second = fixture.0.path().join("second.yaml");
        fs::write(&first, "worker:\n  deliveryBudgetSeconds: 700\n  extraEnv:\n    - name: NUMERIC_STRING\n      value: '8080'\napi:\n  podLabels:\n    example.com/key: 'off'\n").unwrap();
        fs::write(&second, "worker:\n  deliveryBudgetSeconds: 800\n  extraEnv: []\napi:\n  githubToken: PLACEHOLDER-file-secret\n").unwrap();
        let files = if reverse {
            [&second, &first]
        } else {
            [&first, &second]
        };
        let output = fixture.run_with_env(
            "healthy",
            "0.9.0",
            "charts/curie",
            &[
                "-f",
                files[0].to_str().unwrap(),
                "--values-file",
                files[1].to_str().unwrap(),
            ],
            &[("VALUES_FILES_REAL_HELM", helm.trim())],
        );
        assert!(output.status.success(), "{}", stderr(&output));
        let applied: Value = serde_json::from_str(&fixture.values(1)).unwrap();
        assert_eq!(
            applied.pointer("/worker/deliveryBudgetSeconds"),
            Some(&serde_json::json!(if reverse { 700 } else { 800 }))
        );
        assert_eq!(
            applied.pointer("/worker/extraEnv"),
            Some(&if reverse {
                serde_json::json!([{"name":"NUMERIC_STRING","value":"8080"}])
            } else {
                serde_json::json!([])
            })
        );
        assert_eq!(
            applied.pointer("/api/podLabels/example.com~1key"),
            Some(&serde_json::json!("off"))
        );
        for path in fixture.captured_paths("render-values") {
            let admitted: Value = serde_json::from_str(&fs::read_to_string(path).unwrap()).unwrap();
            assert_eq!(
                admitted, applied,
                "admission and Apply used different overlays"
            );
        }
        assert!(!stderr(&output).contains("PLACEHOLDER-file-secret"));
        assert!(!String::from_utf8_lossy(&output.stdout).contains("PLACEHOLDER-file-secret"));
        assert!(!fixture
            .argv()
            .iter()
            .flatten()
            .any(|arg| arg.contains("PLACEHOLDER-file-secret")));
    }
}

#[test]
fn explicit_file_repairs_a_retained_config_conflict_before_admission() {
    // @spec CLUSTER-VALUES-FILES c3
    let helm = Command::new("sh")
        .args(["-c", "command -v helm"])
        .output()
        .unwrap();
    assert!(helm.status.success(), "real Helm required");
    let helm = String::from_utf8(helm.stdout).unwrap();
    let fixture = Fixture::new(Some(&conflict_values("999").to_string()));
    let file = fixture.0.path().join("repair.yaml");
    fs::write(&file, "worker:\n  extraEnv: []\n").unwrap();
    let output = fixture.run_with_env(
        "healthy",
        "0.9.0",
        "charts/curie",
        &["-f", file.to_str().unwrap()],
        &[("VALUES_FILES_REAL_HELM", helm.trim())],
    );
    assert!(
        output.status.success(),
        "admission used superseded retained values: {}",
        stderr(&output)
    );
    let applied: Value = serde_json::from_str(&fixture.values(1)).unwrap();
    assert_eq!(
        applied.pointer("/worker/extraEnv"),
        Some(&serde_json::json!([]))
    );
}

#[test]
fn upgrade_file_inline_credentials_replace_retained_secret_references() {
    // @spec CLUSTER-VALUES-FILES c1, CLUSTER-VALUES-FILES c3, CLUSTER-VALUES-FILES c4
    let helm = Command::new("sh")
        .args(["-c", "command -v helm"])
        .output()
        .unwrap();
    assert!(helm.status.success());
    let helm = String::from_utf8(helm.stdout).unwrap();
    let fixture = Fixture::new(Some(
        r#"{"agentSandbox":{"runner":{"credentialsExistingSecret":"old-model","credentialsExistingSecretKey":"token"}},"api":{"githubTokenExistingSecret":"old-github","githubTokenExistingSecretKey":"token"},"postgres":{"existingSecret":"old-postgres"}}"#,
    ));
    let file = fixture.0.path().join("credential-replacements.yaml");
    fs::write(&file, "agentSandbox:\n  runner:\n    credentials: PLACEHOLDER-new-model\napi:\n  githubToken: PLACEHOLDER-new-github\npostgres:\n  auth:\n    password: PLACEHOLDER-new-postgres\n").unwrap();
    let output = fixture.run_with_env(
        "healthy",
        "0.9.0",
        "charts/curie",
        &["-f", file.to_str().unwrap()],
        &[("VALUES_FILES_REAL_HELM", helm.trim())],
    );
    assert!(output.status.success(), "{}", stderr(&output));
    let applied: Value = serde_json::from_str(&fixture.values(1)).unwrap();
    for (path, replacement) in [
        ("/agentSandbox/runner/credentials", "PLACEHOLDER-new-model"),
        ("/api/githubToken", "PLACEHOLDER-new-github"),
        ("/postgres/auth/password", "PLACEHOLDER-new-postgres"),
    ] {
        assert_eq!(
            applied.pointer(path).and_then(Value::as_str),
            Some(replacement),
            "file replacement lost at {path}"
        );
        assert!(!visible(&output).contains(replacement));
        assert!(!fixture
            .argv()
            .iter()
            .flatten()
            .any(|arg| arg.contains(replacement)));
    }
    for path in [
        "/agentSandbox/runner/credentialsExistingSecret",
        "/agentSandbox/runner/credentialsExistingSecretKey",
        "/api/githubTokenExistingSecret",
        "/api/githubTokenExistingSecretKey",
        "/postgres/existingSecret",
    ] {
        assert!(
            applied
                .pointer(path)
                .is_none_or(|value| value.as_str() == Some("")),
            "retained reference still active: {path}"
        );
    }
    for path in fixture.captured_paths("render-values") {
        let admitted: Value = serde_json::from_str(&fs::read_to_string(path).unwrap()).unwrap();
        assert_eq!(admitted, applied);
    }
}

#[test]
fn upgrade_refuses_before_render_when_captured_overlay_cannot_be_materialized() {
    // @spec CLUSTER-VALUES-FILES c3, CLUSTER-VALUES-FILES c4
    let fixture = Fixture::new(Some(r#"{"worker":{"deliveryBudgetSeconds":600}}"#));
    let tmp = fixture.0.path().join("owned-temp");
    fs::create_dir(&tmp).unwrap();
    let output = fixture.run_with_env(
        "healthy",
        "0.9.0",
        "charts/curie",
        &[],
        &[
            ("TMPDIR", tmp.to_str().unwrap()),
            (
                "VALUES_FILES_REMOVE_TMP_AFTER_SCHEMA_PROBE",
                tmp.to_str().unwrap(),
            ),
        ],
    );
    assert!(!tmp.exists(), "fixture did not inject the failure");
    assert!(!output.status.success());
    assert!(
        visible(&output).contains("could not prepare target metadata values"),
        "{}",
        visible(&output)
    );
    assert!(
        !fixture
            .argv()
            .iter()
            .any(|args| args.iter().any(|arg| arg == "templates/schema-compat.yaml")),
        "metadata was admitted without its overlay"
    );
    // Ownership acquisition/release precedes admission by existing policy.
    assert!(fixture.helm_upgrades().is_empty());
    assert!(
        fixture.records().is_empty(),
        "lifecycle checkpoint advanced after metadata refusal"
    );
}

/// Whether the record lists `phase` as completed.
fn record_completed(record: &Value, phase: &str) -> bool {
    record["completed"]
        .as_array()
        .is_some_and(|done| done.iter().any(|item| item == phase))
}

/// #4321 review P1: a run interrupted after Apply cleared acme-bot's
/// owner-built layer resumes from values that no longer bind acme-bot. The
/// checkpoint carries the original canary expectations, so the resumed canary
/// still checks acme-bot's template, finds it on the old layer, and does not
/// commit known-good.
#[test]
fn resumed_canary_checks_a_layer_apply_already_cleared() {
    let values = serde_json::json!({
        "agentSandbox": {"runnerImages": {"acme-bot": LAYER_BOT}}
    });
    let fixture = Fixture::new(Some(&values.to_string()));
    let first = fixture.local_env(
        "healthy",
        &[("CURIE_UPGRADE_TEST_INTERRUPT_AFTER", "apply")],
    );
    assert!(!first.status.success(), "{}", visible(&first));
    assert!(
        visible(&first).contains("interrupted"),
        "{}",
        visible(&first)
    );
    assert_eq!(fixture.helm_upgrades().len(), 1, "{:?}", fixture.argv());
    assert!(
        values_doc(&fixture.values(1))
            .pointer("/agentSandbox/runnerImages/acme-bot")
            .is_none(),
        "Apply cleared the owner-built layer"
    );
    let interrupted = fixture.last_record();
    assert_eq!(interrupted["status"], "in_progress", "{interrupted}");
    assert!(record_completed(&interrupted, "apply"), "{interrupted}");
    assert_eq!(
        interrupted["runner_canary"],
        serde_json::json!([["acme-bot", "PlatformRunner"]]),
        "the checkpoint records the plan's canary expectations: {interrupted}"
    );

    let second = fixture.local("stale-cleared-template");
    let body = json(&second);
    assert_eq!(body["resumed"], true, "{body}");
    assert_eq!(
        fixture.helm_upgrades().len(),
        1,
        "the resume does not apply again: {:?}",
        fixture.argv()
    );
    assert!(
        fixture.issued(&["kubectl", "-n", "ns", "get", SANDBOX_TEMPLATES]),
        "the resumed canary reads the templates: {:?}",
        fixture.argv()
    );
    assert_eq!(body["canary"]["passed"], false, "{body}");
    assert_eq!(body["status"], "failed", "{body}");
    assert_eq!(body["phase"], "canary", "{body}");
    assert_ne!(body["known_good_version"], "0.9.0", "{body}");
    let reason = body["fail_forward"]["reason"].as_str().unwrap_or("");
    assert!(reason.contains("acme-bot"), "{body}");
    assert!(reason.contains(LAYER_BOT), "the stale layer: {body}");
    let record = fixture.last_record();
    assert!(
        !record_completed(&record, "commit"),
        "Commit must not run after a failed canary: {record}"
    );
    assert_ne!(record["known_good_version"], "0.9.0", "{record}");
}

/// #4321 review P2: a same-version rerun applies nothing, so every binding is
/// kept as it is. Here neither runner can be resolved (no target chart values,
/// and the recording `helm history` fails), which used to plan clears for an
/// Apply that never runs and then fail the canary against the unchanged
/// templates. No registry lookup, no overlay edit, no claim retirement.
#[test]
fn same_version_rerun_keeps_bindings_when_the_runner_cannot_be_resolved() {
    let registry = stock_registry(true);
    let values = serde_json::json!({
        "agentSandbox": {"runnerImages": {
            "acme-bot": LAYER_BOT,
            "dark-factory": STOCK_OLD
        }}
    });
    let fixture = Fixture::new(Some(&values.to_string()));
    let output = run_stock(&fixture, "resumed-applied", &registry.base_url, &[]);
    assert!(output.status.success(), "{}", visible(&output));
    let body = json(&output);
    assert_eq!(body["unchanged"], true, "{body}");
    assert_eq!(body["status"], "succeeded", "{body}");
    assert_eq!(body["canary"]["passed"], true, "{body}");
    assert_eq!(body["known_good_version"], "0.9.0", "{body}");
    assert!(fixture.helm_upgrades().is_empty(), "{:?}", fixture.argv());
    assert!(
        claim_deletes(&fixture).is_empty(),
        "nothing is retired: {:?}",
        fixture.argv()
    );
    assert!(
        fixture.issued(&["kubectl", "-n", "ns", "get", SANDBOX_TEMPLATES]),
        "the canary still checks the kept bindings: {:?}",
        fixture.argv()
    );
    assert!(
        registry.recorded().is_empty(),
        "a same-version rerun asks the registry nothing: {:?}",
        registry
            .recorded()
            .into_iter()
            .map(|r| r.path)
            .collect::<Vec<_>>()
    );
    let lines: Vec<&str> = body["plan"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    assert!(
        !lines.iter().any(|line| {
            line.starts_with("runner layers") || line.starts_with("stock runner layers")
        }),
        "a same-version rerun clears and rebinds nothing: {lines:?}"
    );
}

/// #4321 review P2: `fullnameOverride: acme-runner` renders
/// `acme-runner-runner` and `acme-runner-agent-dark-factory-runner`. The
/// canary derives the fullname the way the chart does, so the correct rebind
/// commits.
#[test]
fn canary_names_templates_from_a_fullname_override_ending_in_runner() {
    let registry = stock_registry(true);
    let fixture = stock_fixture();
    let mut values: Value =
        serde_json::from_str(&fs::read_to_string(fixture.0.path().join("retained.json")).unwrap())
            .unwrap();
    values["fullnameOverride"] = Value::from("acme-runner");
    fixture.set_retained(&values);
    let output = run_stock(&fixture, "healthy", &registry.base_url, &[]);
    assert!(output.status.success(), "{}", visible(&output));
    let body = json(&output);
    assert_eq!(body["status"], "succeeded", "{body}");
    assert_eq!(body["canary"]["passed"], true, "{body}");
    assert_eq!(body["known_good_version"], "0.9.0", "{body}");
    let applied = values_doc(&fixture.values(1));
    assert_eq!(
        applied.pointer("/fullnameOverride").and_then(Value::as_str),
        Some("acme-runner"),
        "{applied}"
    );
    assert_eq!(
        applied
            .pointer("/agentSandbox/runnerImages/dark-factory")
            .and_then(Value::as_str),
        Some(stock_new().as_str()),
        "{applied}"
    );
    assert!(
        fixture.issued(&["kubectl", "-n", "ns", "get", SANDBOX_TEMPLATES]),
        "{:?}",
        fixture.argv()
    );
}

/// #4321 review round 2 P2: a `fullnameOverride` present only in the target
/// chart's defaults (`helm show values`) still names the templates, because
/// Helm renders chart defaults beneath the retained overlay. The retained
/// overlay omits it, so the canary must read the effective value to find
/// `acme-runner-agent-dark-factory-runner` and pass the correct rebind.
#[test]
fn canary_names_templates_from_a_fullname_override_set_only_in_chart_defaults() {
    let registry = stock_registry(true);
    let fixture = stock_fixture();
    fixture.set_chart_values(&serde_json::json!({
        "fullnameOverride": "acme-runner",
        "agentSandbox": {"runner": {
            "image": "ghcr.io/curie-eng/curie-runner",
            "digest": index_digest(STOCK_BASE_INDEX)
        }}
    }));
    let output = run_stock(&fixture, "healthy", &registry.base_url, &[]);
    assert!(output.status.success(), "{}", visible(&output));
    let body = json(&output);
    assert_eq!(body["status"], "succeeded", "{body}");
    assert_eq!(body["canary"]["passed"], true, "{body}");
    assert_eq!(body["known_good_version"], "0.9.0", "{body}");
    let applied = values_doc(&fixture.values(1));
    assert!(
        applied.pointer("/fullnameOverride").is_none(),
        "the retained overlay does not carry the chart default: {applied}"
    );
    assert_eq!(
        applied
            .pointer("/agentSandbox/runnerImages/dark-factory")
            .and_then(Value::as_str),
        Some(stock_new().as_str()),
        "{applied}"
    );
    assert!(
        fixture.issued(&["kubectl", "-n", "ns", "get", SANDBOX_TEMPLATES]),
        "{:?}",
        fixture.argv()
    );
}

const REPOSITORY_RUNNER_REGISTRY: &str = "registry.example.com/acme";
const REPOSITORY_RUNNER_IMAGE: &str = "registry.example.com/acme/curie-repo-runner";
const CATALOG_RUNNER_REPO: &str = "acme-corp/acme-bot";
const CUSTOM_RUNNER_REPO: &str = "acme-corp/acme-custom";

fn repository_runner_digest(character: char) -> String {
    format!("sha256:{}", character.to_string().repeat(64))
}

/// ADR 0216 Decision 8: retained receipts, binding metadata, Docker settings,
/// custom inputs and repositories without an override all cross the Helm boundary.
fn repository_runner_upgrade_values() -> Value {
    let catalog = serde_json::json!({
        "tools": ["uv", "docker-cli"],
        "image": format!("{REPOSITORY_RUNNER_IMAGE}@{}", repository_runner_digest('a')),
        "base": repository_runner_digest('b'),
        "platformDigests": {
            "linux/amd64": repository_runner_digest('c'),
            "linux/arm64": repository_runner_digest('d'),
        }
    });
    let mut custom = catalog.clone();
    custom["image"] = Value::from(format!(
        "registry.example.com/acme/custom-runner@{}",
        repository_runner_digest('e')
    ));
    custom["dockerfile"] = Value::from("ci/Dockerfile.runner");
    custom["probes"] = serde_json::json!([
        {"name": "custom", "command": ["custom", "--version"]}
    ]);
    serde_json::json!({
        "factory": {
            "enabled": true,
            "sandboxEgress": {"acme-bot": true},
            "intake": "poll",
            "trackers": [
                {"name": "github", "kind": "github", "label": "curie-factory"},
                {"name": "jira", "kind": "jira_cloud", "host": "example.atlassian.net"}
            ],
            "docker": {"daemonImage": format!(
                "registry.example.com/acme/daemon@{}", repository_runner_digest('f')
            )},
            "bindings": [
                {
                    "name": "primary", "tracker": "github", "trackerScopeId": "1",
                    "agent": "acme-bot", "operatorMetadata": {"keep": true},
                    "repos": [
                        {
                            "alias": "bot", "codeHost": "github", "projectId": "1",
                            "path": CATALOG_RUNNER_REPO, "base": "main", "runner": catalog,
                            "ci": {"required": {"key": "checks", "paths": [".github/workflows/checks.yml"]}},
                            "docker": {"enabled": true, "egressAllowlist": [{"cidr": "192.0.2.0/24", "ports": [{"port": 443}]}]},
                            "operatorMetadata": {"repository": "keep"}
                        },
                        {
                            "alias": "custom", "codeHost": "github", "projectId": "2",
                            "path": CUSTOM_RUNNER_REPO, "base": "next", "runner": custom,
                            "docker": {"enabled": false}
                        },
                        {"alias": "plain", "codeHost": "github", "path": "acme-corp/acme-plain", "base": "main"}
                    ]
                },
                {
                    "name": "peer", "tracker": "jira", "trackerScopeId": "3", "agent": "acme-peer",
                    "repos": [{"alias": "peer", "codeHost": "bitbucket", "path": "acme-corp/acme-peer", "base": "release"}]
                }
            ]
        },
        "agentSandbox": {"connectorSecrets": {"acme-bot": {"API_TOKEN": "acme-api-key"}}},
        "worker": {"deliveryBudgetSeconds": 777}
    })
}

/// Extend the existing process recorder only for this fixture. Its shared argv
/// log orders Docker, Helm and kubectl calls; its values capture stays unchanged.
/// Docker response shapes follow:
/// https://docs.docker.com/reference/cli/docker/buildx/bake/#metadata-file
/// https://docs.docker.com/reference/cli/docker/buildx/imagetools/inspect/#format
/// The platform-keyed Image configs also follow the observed Buildx recording
/// preserved in `cli/tests/repo_runner.rs`, `recorded_image_configs`.
const REPOSITORY_RUNNER_DOCKER_DISPATCH: &str = r#"def repository_build_digest(number, part=0):
    return "sha256:" + "6789012345abcdef"[((number - 1) * 3 + part) % 16] * 64

def repository_builds():
    return [(number, json.loads(path.read_text()))
            for number, path in enumerate(captured("repo-bake", ".json"), 1)]

# Helm GetValues.AllValues coalesces the installed chart defaults and retained
# values: https://github.com/helm/helm/blob/v3.20.0/pkg/action/get_values.go
def repository_computed_values():
    values = copy.deepcopy(chart_values())
    def merge(target, source):
        for key, value in source.items():
            if value is None:
                target.pop(key, None)
            elif isinstance(value, dict) and isinstance(target.get(key), dict):
                merge(target[key], value)
            else:
                target[key] = copy.deepcopy(value)
    merge(values, release_values(flag_value("--revision")))
    return values

ordinary_sandbox_templates = sandbox_templates
def sandbox_templates():
    items = ordinary_sandbox_templates()
    values = release_values()
    factory = values.get("factory") or {}
    agents = [agent for agent, enabled in (factory.get("sandboxEgress") or {}).items() if enabled is True]
    if len(agents) != 1:
        return items
    seen = set()
    for binding in factory.get("bindings") or []:
        for repo in binding.get("repos") or []:
            runner = repo.get("runner")
            if not runner:
                continue
            image = runner["image"]
            digest = image.rsplit("@", 1)[-1]
            if digest in seen:
                continue
            seen.add(digest)
            name = f"{fullname(values)}-agent-{agents[0]}-img-{digest.removeprefix('sha256:')[:12]}-runner"
            if not runner.get("dockerfile"):
                fault = os.environ.get("UPGRADE_REPO_RUNNER_TEMPLATE_FAULT")
                if fault == "missing":
                    continue
                if fault == "stale":
                    image = "registry.example.com/acme/curie-repo-runner@sha256:" + "a" * 64
            items.append(sandbox_template(name, image))
    return items

if program == "docker":
    if os.environ.get("UPGRADE_REPO_RUNNER_REJECT_LOOKUP"):
        print("synthetic registry unavailable", file=sys.stderr)
        sys.exit(69)
    if args[:2] == ["buildx", "bake"]:
        bake_file = flag_value("-f") or flag_value("--file")
        if not bake_file:
            print("recording Docker requires a bake definition", file=sys.stderr)
            sys.exit(64)
        capture("repo-bake", ".json", bake_file)
        number = len(captured("repo-bake", ".json"))
        if number == int(os.environ.get("UPGRADE_REPO_RUNNER_FAIL_BUILD_AT", "0")):
            print("synthetic repository runner bake failure", file=sys.stderr)
            sys.exit(17)
        metadata_file = flag_value("--metadata-file")
        if not metadata_file:
            print("recording Docker requires a metadata file", file=sys.stderr)
            sys.exit(64)
        Path(metadata_file).write_text(json.dumps({
            "curie-runner": {"containerimage.digest": repository_build_digest(number)}
        }))
        sys.exit(0)
    if args[:3] == ["buildx", "imagetools", "inspect"]:
        reference = args[3]
        number = next((number for number, _ in repository_builds()
                       if reference.rsplit("@", 1)[-1] == repository_build_digest(number)), None)
        if "--raw" in args:
            if number is None:
                print("recording Docker only serves indexes this fixture built", file=sys.stderr)
                sys.exit(64)
            if os.environ.get("UPGRADE_REPO_RUNNER_INVALID_INDEX"):
                emit({"schemaVersion": 2, "manifests": []})
            emit({"schemaVersion": 2, "mediaType": "application/vnd.oci.image.index.v1+json", "manifests": [
                {"mediaType": "application/vnd.oci.image.manifest.v1+json", "digest": repository_build_digest(number, 1),
                 "size": 2101, "platform": {"os": "linux", "architecture": "amd64"}},
                {"mediaType": "application/vnd.oci.image.manifest.v1+json", "digest": repository_build_digest(number, 2),
                 "size": 2101, "platform": {"os": "linux", "architecture": "arm64"}}
            ]})
        bases = [bake["target"]["curie-catalog"]["args"]["CURIE_PLATFORM_RUNNER"]
                 for _, bake in repository_builds()]
        layers = ["sha256:" + "1" * 64]
        if number is not None:
            layers.append("sha256:" + "2" * 64)
        elif reference not in bases:
            print("recording Docker only serves captured build bases", file=sys.stderr)
            sys.exit(64)
        emit({"linux/" + arch: {"os": "linux", "architecture": arch,
              "rootfs": {"type": "layers", "diff_ids": layers}}
              for arch in ["amd64", "arm64"]})

if program == "helm" and args[:2] == ["get", "values"] and "--all" in args:
    emit(repository_computed_values())

if program == "helm" and args[:1] == ["template"] and not any(arg.startswith("--show-only") for arg in args):
    values_file = flag_value("-f")
    values = json.loads(Path(values_file).read_text()) if values_file else {}
    built = {repository_build_digest(number) for number, _ in repository_builds()}
    has_receipt = any((repo.get("runner") or {}).get("image", "").rsplit("@", 1)[-1] in built
                      for binding in (values.get("factory") or {}).get("bindings") or []
                      for repo in binding.get("repos") or [])
    if has_receipt:
        capture("repo-final-render", ".json", values_file)
        if os.environ.get("UPGRADE_REPO_RUNNER_FINAL_RENDER_FAIL"):
            print("Error: receipt-bearing repository runner values rejected", file=sys.stderr)
            sys.exit(1)
        if os.environ.get("UPGRADE_REPO_RUNNER_FINAL_TIMEOUT"):
            scenario["drain_annotation"] = os.environ["UPGRADE_REPO_RUNNER_FINAL_TIMEOUT"]

if program == "helm":"#;

fn repository_runner_upgrade_fixture(values: &Value) -> Fixture {
    let fixture = Fixture::new(Some(&values.to_string()));
    fixture.set_chart_values(&serde_json::json!({
        "agentSandbox": {"runner": {
            "image": "ghcr.io/curie-eng/curie-runner",
            "digest": index_digest(STOCK_BASE_INDEX)
        }}
    }));
    let recorder = include_str!("data/upgrade-driver.py").replacen(
        "if program == \"helm\":",
        REPOSITORY_RUNNER_DOCKER_DISPATCH,
        1,
    );
    for name in ["docker", "helm", "kubectl"] {
        let path = fixture.0.path().join(name);
        fs::write(&path, &recorder).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
    }
    fixture
}

fn repository_runner_build_calls(fixture: &Fixture) -> Vec<Vec<String>> {
    fixture
        .argv()
        .into_iter()
        .filter(|call| {
            argv_starts(call, &["docker", "buildx", "bake"])
                || argv_starts(call, &["docker", "buildx", "build"])
                || argv_starts(call, &["docker", "build"])
        })
        .collect()
}

/// Read installed values through the same external process boundary after a
/// failed build. The recorder exposes an applied overlay only after Helm ran.
fn repository_runner_installed_values(fixture: &Fixture) -> Value {
    let output = Command::new(fixture.0.path().join("helm"))
        .args(["get", "values", "rel", "-n", "ns", "-o", "json"])
        .env("UPGRADE_DRIVER_ROOT", fixture.0.path())
        .env("UPGRADE_DRIVER_SCENARIO", "healthy")
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", visible(&output));
    values_doc(&stdout(&output))
}

#[test]
fn repository_runner_upgrade_rebuilds_catalog_receipt_before_single_helm_apply() {
    let before = repository_runner_upgrade_values();
    let fixture = repository_runner_upgrade_fixture(&before);
    let output = fixture.local("healthy");
    assert!(output.status.success(), "{}", visible(&output));
    assert_eq!(json(&output)["status"], "succeeded", "{}", visible(&output));
    assert_eq!(fixture.helm_upgrades().len(), 1, "{:?}", fixture.argv());
    let builds = repository_runner_build_calls(&fixture);
    assert_eq!(builds.len(), 1, "{:?}", fixture.argv());
    assert!(argv_starts(&builds[0], &["docker", "buildx", "bake"]));

    let argv = fixture.argv();
    let apply = argv
        .iter()
        .position(|call| argv_starts(call, &["helm", "upgrade"]))
        .unwrap();
    let built_index = repository_runner_digest('6');
    let built_image = format!("{REPOSITORY_RUNNER_IMAGE}@{built_index}");
    assert!(
        argv.iter()
            .enumerate()
            .filter(|(_, call)| argv_starts(call, &["docker"]))
            .all(|(index, _)| index < apply),
        "build and receipt inspection must finish before Helm applies: {argv:?}"
    );
    assert!(
        argv[..apply].iter().any(|call| {
            argv_starts(call, &["docker", "buildx", "imagetools", "inspect"])
                && call.iter().any(|arg| arg == &built_image)
        }),
        "the pushed image must be inspected before its receipt is applied: {argv:?}"
    );
    let bake: Value =
        serde_json::from_str(&fs::read_to_string(&fixture.captured_paths("repo-bake")[0]).unwrap())
            .unwrap();
    assert_eq!(
        bake.pointer("/target/curie-catalog/args/CURIE_PLATFORM_RUNNER"),
        Some(&Value::from(platform_runner())),
        "the build must use the target platform runner: {bake}"
    );
    assert_eq!(
        bake.pointer("/target/curie-runner/platforms"),
        Some(&serde_json::json!(["linux/amd64", "linux/arm64"])),
        "{bake}"
    );
    let tag = bake["target"]["curie-runner"]["tags"][0]
        .as_str()
        .expect("pushed repository runner tag");
    assert!(
        tag.starts_with(&format!("{REPOSITORY_RUNNER_IMAGE}:")),
        "{bake}"
    );
    let catalog = bake["target"]["curie-catalog"]["dockerfile-inline"]
        .as_str()
        .expect("catalog Dockerfile");
    for tool in ["curie-tool-uv", "curie-tool-docker-cli"] {
        assert!(catalog.contains(tool), "missing {tool}: {catalog}");
    }

    let mut expected = before["factory"].clone();
    let receipt = &mut expected["bindings"][0]["repos"][0]["runner"];
    receipt["image"] = Value::from(built_image);
    receipt["base"] = Value::from(index_digest(STOCK_BASE_INDEX));
    receipt["platformDigests"] = serde_json::json!({
        "linux/amd64": repository_runner_digest('7'),
        "linux/arm64": repository_runner_digest('8'),
    });
    let applied = values_doc(&fixture.values(1));
    assert_eq!(applied["factory"], expected, "{applied}");
    assert_eq!(applied["agentSandbox"], before["agentSandbox"], "{applied}");
    assert_eq!(
        applied.pointer("/worker/deliveryBudgetSeconds"),
        before.pointer("/worker/deliveryBudgetSeconds"),
        "{applied}"
    );
}

#[test]
fn repository_runner_upgrade_preserves_custom_dockerfile_and_names_rebuild_remedy() {
    for dry_run in [false, true] {
        let mut before = repository_runner_upgrade_values();
        before["factory"]["bindings"][0]["repos"]
            .as_array_mut()
            .unwrap()
            .remove(0);
        let fixture = repository_runner_upgrade_fixture(&before);
        let flags: &[&str] = if dry_run { &["--dry-run"] } else { &[] };
        let output = fixture.run_with("healthy", "0.9.0", "charts/curie", flags);
        assert!(output.status.success(), "{}", visible(&output));
        let body = json(&output);
        let lines: Vec<&str> = body["plan"]
            .as_array()
            .expect("upgrade plan")
            .iter()
            .map(|line| line.as_str().expect("plan line"))
            .collect();
        let plan = lines.join("\n");
        assert!(plan.contains(CUSTOM_RUNNER_REPO), "{plan}");
        assert!(plan.contains("ci/Dockerfile.runner"), "{plan}");
        assert!(
            lines.iter().any(|line| {
                let words: Vec<&str> = line.split_whitespace().collect();
                let argument = |flag: &str| {
                    words
                        .windows(2)
                        .find(|pair| pair[0] == flag)
                        .map(|pair| pair[1])
                };
                let Some(spec) = argument("--repo-runner") else {
                    return false;
                };
                if argument("--registry") != Some(REPOSITORY_RUNNER_REGISTRY) {
                    return false;
                }
                let build = line.contains("curie build --repo-runner ")
                    && !spec.starts_with('-')
                    && !spec.contains('=')
                    && spec != "ci/Dockerfile.runner"
                    && argument("--runner-image") == Some(platform_runner().as_str());
                let factory = line.contains("curie cluster factory ")
                    && spec
                        .strip_prefix(&format!("{CUSTOM_RUNNER_REPO}="))
                        .is_some_and(|file| !file.is_empty() && file != "ci/Dockerfile.runner");
                build || factory
            }),
            "custom runners need a repository spec file and a usable rebuild command: {plan}"
        );
        assert!(
            repository_runner_build_calls(&fixture).is_empty(),
            "{:?}",
            fixture.argv()
        );
        if dry_run {
            assert!(mutating_calls(&fixture).is_empty(), "{:?}", fixture.argv());
        } else {
            assert_eq!(fixture.helm_upgrades().len(), 1, "{:?}", fixture.argv());
            let applied = values_doc(&fixture.values(1));
            assert_eq!(applied["factory"], before["factory"], "{applied}");
        }
    }
}

fn assert_repository_runner_build_failure(before: Value, fail_at: &str, expected_builds: usize) {
    let fixture = repository_runner_upgrade_fixture(&before);
    let output = fixture.local_env("healthy", &[("UPGRADE_REPO_RUNNER_FAIL_BUILD_AT", fail_at)]);
    assert!(!output.status.success(), "{}", visible(&output));
    assert_eq!(
        repository_runner_build_calls(&fixture).len(),
        expected_builds,
        "the failing Docker process must actually be reached: {:?} / {}",
        fixture.argv(),
        visible(&output)
    );
    assert!(fixture.helm_upgrades().is_empty(), "{:?}", fixture.argv());
    assert!(
        fixture.captured_paths("values").is_empty(),
        "no successful build receipt may be applied after any build fails"
    );
    assert!(claim_deletes(&fixture).is_empty(), "{:?}", fixture.argv());
    assert_repository_runner_terminal_apply_failure(&fixture, &output);
    let installed = repository_runner_installed_values(&fixture);
    assert_eq!(installed["factory"], before["factory"], "{installed}");
    assert_eq!(
        installed["agentSandbox"], before["agentSandbox"],
        "{installed}"
    );
    let body = json(&output);
    let command = body["fail_forward"]["command"]
        .as_str()
        .unwrap_or_else(|| panic!("fail_forward.command must be a string: {body}"));
    assert!(
        command.contains("cluster upgrade --to"),
        "{command} / {body}"
    );
    assert!(
        !command.contains("rollback"),
        "a build failure before Helm must not advise rollback: {command} / {body}"
    );
    let reason = body["fail_forward"]["reason"]
        .as_str()
        .unwrap_or_else(|| panic!("fail_forward.reason must be a string: {body}"));
    assert!(reason.contains("before Helm"), "{reason} / {body}");
    assert!(reason.contains("unchanged"), "{reason} / {body}");
}

#[test]
fn repository_runner_upgrade_first_build_failure_keeps_installed_bindings() {
    assert_repository_runner_build_failure(repository_runner_upgrade_values(), "1", 1);
}

#[test]
fn repository_runner_upgrade_later_build_failure_applies_no_partial_receipts() {
    let mut before = repository_runner_upgrade_values();
    let mut second = before["factory"]["bindings"][0]["repos"][0].clone();
    second["alias"] = Value::from("web");
    second["path"] = Value::from("acme-corp/acme-web");
    second["runner"]["tools"] = serde_json::json!(["pnpm"]);
    second["docker"]["enabled"] = Value::from(false);
    before["factory"]["bindings"][1]["repos"]
        .as_array_mut()
        .unwrap()
        .push(second);
    assert_repository_runner_build_failure(before, "2", 2);
}

#[test]
fn repository_runner_upgrade_same_base_succeeds_without_rebuilding() {
    let mut before = repository_runner_upgrade_values();
    before["factory"]["bindings"][0]["repos"][0]["runner"]["base"] =
        Value::from(index_digest(STOCK_BASE_INDEX));
    let fixture = repository_runner_upgrade_fixture(&before);
    // This still changes the chart from 0.8.6 to 0.9.0. Only the receipt's
    // platform base is already current, so a same-version shortcut cannot pass.
    let output = fixture.local("healthy");
    assert!(output.status.success(), "{}", visible(&output));
    assert_eq!(json(&output)["status"], "succeeded", "{}", visible(&output));
    assert_eq!(fixture.helm_upgrades().len(), 1, "{:?}", fixture.argv());
    assert!(
        repository_runner_build_calls(&fixture).is_empty(),
        "{:?}",
        fixture.argv()
    );
    let applied = values_doc(&fixture.values(1));
    assert_eq!(applied["factory"], before["factory"], "{applied}");
}

#[test]
fn repository_runner_upgrade_dry_run_plans_rebuild_without_docker_or_helm_apply() {
    let before = repository_runner_upgrade_values();
    let fixture = repository_runner_upgrade_fixture(&before);
    let output = fixture.run_with("healthy", "0.9.0", "charts/curie", &["--dry-run"]);
    assert!(output.status.success(), "{}", visible(&output));
    let body = json(&output);
    let lines: Vec<&str> = body["plan"]
        .as_array()
        .expect("dry-run plan")
        .iter()
        .map(|line| line.as_str().expect("plan line"))
        .collect();
    let plan = lines.join("\n");
    assert!(
        lines
            .iter()
            .any(|line| line.contains(CATALOG_RUNNER_REPO) && line.contains("build")),
        "dry-run must name the catalog repository it will rebuild: {plan}"
    );
    assert!(plan.contains(REPOSITORY_RUNNER_REGISTRY), "{plan}");
    assert!(plan.contains(&platform_runner()), "{plan}");
    assert!(
        repository_runner_build_calls(&fixture).is_empty(),
        "{:?}",
        fixture.argv()
    );
    assert!(fixture.captured_paths("repo-bake").is_empty());
    assert!(mutating_calls(&fixture).is_empty(), "{:?}", fixture.argv());
    let installed = repository_runner_installed_values(&fixture);
    assert_eq!(installed["factory"], before["factory"], "{installed}");
}

fn repository_runner_two_catalog_values() -> Value {
    let mut values = repository_runner_upgrade_values();
    values["factory"]["bindings"][0]["repos"][0]["runner"]["probes"] =
        serde_json::json!([{"name": "python", "command": ["python3", "--version"]}]);
    let mut second = values["factory"]["bindings"][0]["repos"][0].clone();
    second["alias"] = Value::from("web");
    second["path"] = Value::from("acme-corp/acme-web");
    second["runner"]["tools"] = serde_json::json!(["pnpm"]);
    second["docker"]["enabled"] = Value::from(false);
    values["factory"]["bindings"][1]["repos"]
        .as_array_mut()
        .unwrap()
        .push(second);
    values
}

fn assert_repository_runner_terminal_apply_failure(fixture: &Fixture, output: &Output) {
    let body = json(output);
    assert_eq!(body["status"], "failed", "{body}");
    assert_eq!(body["phase"], "apply", "{body}");
    assert_eq!(body["known_good_version"], "0.8.6", "{body}");
    let record = fixture.last_record();
    assert_eq!(record["status"], "failed", "{record}");
    assert_eq!(record["failed_phase"], "apply", "{record}");
    assert!(record_completed(&record, "migrate"), "{record}");
    assert!(!record_completed(&record, "apply"), "{record}");
    assert!(!record_completed(&record, "commit"), "{record}");
    assert_ownership_released(fixture);
}

/// The operator's pinned target overrides chart defaults even without any
/// ordinary runner layer. Both receipts enter one final rendered document.
#[test]
fn repository_runner_upgrade_two_receipts_use_operator_target_and_final_render() {
    let helm = Command::new("sh")
        .args(["-c", "command -v helm"])
        .output()
        .unwrap();
    assert!(
        helm.status.success(),
        "real Helm required to parse operator values"
    );
    let helm = String::from_utf8(helm.stdout).unwrap();
    let mut before = repository_runner_two_catalog_values();
    before["fullnameOverride"] = Value::from("acme-upgrade");
    assert!(before.pointer("/agentSandbox/runnerImages").is_none());
    let fixture = repository_runner_upgrade_fixture(&before);
    let target_digest = repository_runner_digest('5');
    let target_image = "registry.example.com:5443/acme/platform-runner";
    let target = format!("{target_image}@{target_digest}");
    let operator = serde_json::json!({"agentSandbox": {"runner": {
        "image": target_image, "digest": target_digest
    }}});
    let file = fixture.0.path().join("operator-values.json");
    fs::write(&file, operator.to_string()).unwrap();
    let output = fixture.run_with_env(
        "healthy",
        "0.9.0",
        "charts/curie",
        &["--values-file", file.to_str().unwrap()],
        &[
            ("VALUES_FILES_REAL_HELM", helm.trim()),
            ("UPGRADE_REPO_RUNNER_FINAL_TIMEOUT", "4100"),
        ],
    );
    assert!(output.status.success(), "{}", visible(&output));
    let body = json(&output);
    assert_eq!(body["status"], "succeeded", "{body}");
    assert_eq!(body["canary"]["passed"], true, "{body}");
    assert_eq!(
        repository_runner_build_calls(&fixture).len(),
        2,
        "{:?}",
        fixture.argv()
    );
    assert_eq!(fixture.helm_upgrades().len(), 1, "{:?}", fixture.argv());
    assert_eq!(fixture.captured_paths("values").len(), 1);

    for path in fixture.captured_paths("repo-bake") {
        let bake = values_doc(&fs::read_to_string(path).unwrap());
        assert_eq!(
            bake.pointer("/target/curie-catalog/args/CURIE_PLATFORM_RUNNER"),
            Some(&Value::from(target.clone())),
            "{bake}"
        );
        assert_eq!(
            bake.pointer("/target/curie-runner/platforms"),
            Some(&serde_json::json!(["linux/amd64", "linux/arm64"])),
            "{bake}"
        );
        assert!(bake.pointer("/target/curie-repository").is_none(), "{bake}");
        let probes = bake["target"]["curie-runner"]["dockerfile-inline"]
            .as_str()
            .expect("probe Dockerfile");
        assert!(
            probes.contains("python3") && probes.contains("--version"),
            "{probes}"
        );
    }

    let mut expected = before["factory"].clone();
    for (binding, repo, index, amd64, arm64) in [(0, 0, '6', '7', '8'), (1, 1, '9', '0', '1')] {
        let receipt = &mut expected["bindings"][binding]["repos"][repo]["runner"];
        receipt["image"] = Value::from(format!(
            "{REPOSITORY_RUNNER_IMAGE}@{}",
            repository_runner_digest(index)
        ));
        receipt["base"] = Value::from(target_digest.clone());
        receipt["platformDigests"] = serde_json::json!({
            "linux/amd64": repository_runner_digest(amd64),
            "linux/arm64": repository_runner_digest(arm64),
        });
    }
    let applied = values_doc(&fixture.values(1));
    assert_eq!(applied["factory"], expected, "{applied}");
    assert_eq!(applied["worker"], before["worker"], "{applied}");
    assert_eq!(
        applied["fullnameOverride"], before["fullnameOverride"],
        "{applied}"
    );
    assert_eq!(
        applied["agentSandbox"]["connectorSecrets"], before["agentSandbox"]["connectorSecrets"],
        "{applied}"
    );
    assert_eq!(
        applied["agentSandbox"]["runner"], operator["agentSandbox"]["runner"],
        "{applied}"
    );
    let rendered = fixture.captured_paths("repo-final-render");
    assert_eq!(
        rendered.len(),
        1,
        "the final receipt document must be rendered"
    );
    assert_eq!(
        fs::read_to_string(&rendered[0]).unwrap(),
        fixture.values(1),
        "the admitted and applied candidate bytes differ"
    );
    let argv = fixture.argv();
    let render = argv
        .iter()
        .rposition(|call| {
            argv_starts(call, &["helm", "template"])
                && !call.iter().any(|arg| arg.starts_with("--show-only"))
        })
        .unwrap();
    let apply = argv
        .iter()
        .position(|call| argv_starts(call, &["helm", "upgrade"]))
        .unwrap();
    assert!(render < apply, "{argv:?}");
    assert!(
        argv.iter()
            .enumerate()
            .filter(|(_, call)| argv_starts(call, &["docker"]))
            .all(|(index, _)| index < render),
        "all builds and readbacks must precede final admission: {argv:?}"
    );
    assert!(
        fixture.helm_upgrades()[0]
            .windows(2)
            .any(|pair| pair == ["--timeout", "4100s"]),
        "Apply must use the final render's timeout: {argv:?}"
    );
    assert!(
        fixture.issued(&["kubectl", "-n", "ns", "get", SANDBOX_TEMPLATES]),
        "{argv:?}"
    );
    assert_ownership_released(&fixture);
}

#[test]
fn repository_runner_upgrade_retained_target_keeps_same_base_without_docker() {
    let mut before = repository_runner_upgrade_values();
    before["agentSandbox"]["runner"] = serde_json::json!({
        "image": "registry.example.com/acme/platform-runner",
        "digest": repository_runner_digest('b')
    });
    let fixture = repository_runner_upgrade_fixture(&before);
    fs::remove_file(fixture.0.path().join("docker")).unwrap();
    let path = crate::support::executable::fixture_python_path(fixture.0.path());
    let path = path.to_str().expect("fixture PATH is utf-8").to_string();
    let output = fixture.local_env("healthy", &[("PATH", &path)]);
    assert!(output.status.success(), "{}", visible(&output));
    assert_eq!(json(&output)["status"], "succeeded", "{}", visible(&output));
    assert_eq!(fixture.helm_upgrades().len(), 1, "{:?}", fixture.argv());
    assert!(!fixture.issued(&["docker"]), "{:?}", fixture.argv());
    assert_eq!(values_doc(&fixture.values(1))["factory"], before["factory"]);
}

#[test]
fn repository_runner_upgrade_tag_only_target_refuses_before_mutation_and_in_dry_run() {
    for dry_run in [false, true] {
        let before = repository_runner_upgrade_values();
        let fixture = repository_runner_upgrade_fixture(&before);
        fixture.set_chart_values(&serde_json::json!({"agentSandbox": {"runner": {
            "image": "registry.example.com/acme/platform-runner", "tag": "target"
        }}}));
        let flags: &[&str] = if dry_run { &["--dry-run"] } else { &[] };
        let output = fixture.run_with("healthy", "0.9.0", "charts/curie", flags);
        assert!(!output.status.success(), "{}", visible(&output));
        let body = json(&output);
        if dry_run {
            assert_eq!(body["dry_run"], true, "{body}");
            let refusal = plan_line(&body, "refusal at validate:");
            assert!(refusal.to_lowercase().contains("digest"), "{refusal}");
        } else {
            let error = body["error"]
                .as_str()
                .expect("Validate refusal error string");
            assert!(error.to_lowercase().contains("digest"), "{error}");
        }
        assert!(
            visible(&output).to_lowercase().contains("digest"),
            "{}",
            visible(&output)
        );
        assert!(!fixture.issued(&["docker"]), "{:?}", fixture.argv());
        assert!(fixture.helm_upgrades().is_empty(), "{:?}", fixture.argv());
        assert!(
            fixture.records().is_empty(),
            "Validate refusal must not checkpoint phases"
        );
        assert!(claim_deletes(&fixture).is_empty(), "{:?}", fixture.argv());
        assert!(fixture.captured_paths("values").is_empty());
        if dry_run {
            assert!(mutating_calls(&fixture).is_empty(), "{:?}", fixture.argv());
        } else {
            assert_ownership_released(&fixture);
        }
        assert_eq!(
            repository_runner_installed_values(&fixture)["factory"],
            before["factory"]
        );
    }
}

#[test]
fn repository_runner_upgrade_invalid_readback_or_final_render_applies_no_receipts() {
    for (fault, expected_builds) in [
        ("UPGRADE_REPO_RUNNER_INVALID_INDEX", 1),
        ("UPGRADE_REPO_RUNNER_FINAL_RENDER_FAIL", 2),
    ] {
        let before = repository_runner_two_catalog_values();
        let fixture = repository_runner_upgrade_fixture(&before);
        let output = fixture.local_env("healthy", &[(fault, "1")]);
        assert!(!output.status.success(), "{}", visible(&output));
        assert_eq!(
            repository_runner_build_calls(&fixture).len(),
            expected_builds,
            "{:?}",
            fixture.argv()
        );
        assert!(
            fixture.issued(&["docker", "buildx", "imagetools", "inspect"]),
            "{:?}",
            fixture.argv()
        );
        if fault == "UPGRADE_REPO_RUNNER_FINAL_RENDER_FAIL" {
            let renders = fixture.captured_paths("repo-final-render");
            assert_eq!(
                renders.len(),
                1,
                "must reject the final receipt-bearing document"
            );
            let final_values = values_doc(&fs::read_to_string(&renders[0]).unwrap());
            for (binding, repo) in [(0, 0), (1, 1)] {
                assert_eq!(
                    final_values["factory"]["bindings"][binding]["repos"][repo]["runner"]["base"],
                    index_digest(STOCK_BASE_INDEX),
                    "{final_values}"
                );
            }
        }
        assert!(fixture.helm_upgrades().is_empty(), "{:?}", fixture.argv());
        assert!(fixture.captured_paths("values").is_empty());
        assert!(claim_deletes(&fixture).is_empty(), "{:?}", fixture.argv());
        assert_repository_runner_terminal_apply_failure(&fixture, &output);
        let installed = repository_runner_installed_values(&fixture);
        assert_eq!(installed["factory"], before["factory"], "{installed}");
        assert_eq!(
            installed["agentSandbox"], before["agentSandbox"],
            "{installed}"
        );
    }
}

#[test]
fn repository_runner_upgrade_resume_before_apply_builds_receipts_once() {
    let before = repository_runner_two_catalog_values();
    let fixture = repository_runner_upgrade_fixture(&before);
    let first = fixture.local_env(
        "healthy",
        &[("CURIE_UPGRADE_TEST_INTERRUPT_AFTER", "migrate")],
    );
    assert!(!first.status.success(), "{}", visible(&first));
    assert!(
        visible(&first).contains("interrupted after durable phase migrate"),
        "{}",
        visible(&first)
    );
    assert!(
        repository_runner_build_calls(&fixture).is_empty(),
        "{:?}",
        fixture.argv()
    );
    assert!(fixture.helm_upgrades().is_empty(), "{:?}", fixture.argv());
    let checkpoint = fixture.last_record();
    assert_eq!(checkpoint["status"], "in_progress", "{checkpoint}");
    assert!(record_completed(&checkpoint, "migrate"), "{checkpoint}");
    assert!(!record_completed(&checkpoint, "apply"), "{checkpoint}");
    assert_ownership_released(&fixture);

    let resumed = fixture.local("healthy");
    assert!(resumed.status.success(), "{}", visible(&resumed));
    let body = json(&resumed);
    assert_eq!(body["resumed"], true, "{body}");
    assert_eq!(body["status"], "succeeded", "{body}");
    assert_eq!(body["known_good_version"], "0.9.0", "{body}");
    assert_eq!(
        repository_runner_build_calls(&fixture).len(),
        2,
        "{:?}",
        fixture.argv()
    );
    assert_eq!(fixture.helm_upgrades().len(), 1, "{:?}", fixture.argv());
    let applied = values_doc(&fixture.values(1));
    for (binding, repo) in [(0, 0), (1, 1)] {
        assert_eq!(
            applied["factory"]["bindings"][binding]["repos"][repo]["runner"]["base"],
            index_digest(STOCK_BASE_INDEX),
            "{applied}"
        );
    }
    assert_ownership_released(&fixture);
}

/// A durable Apply skips another Helm invocation. If only its final checkpoint
/// write was lost, retained serving receipts still prevent another build.
#[test]
fn repository_runner_upgrade_resume_after_apply_does_not_rebuild_serving_receipts() {
    for durable_apply in [true, false] {
        let fixture = repository_runner_upgrade_fixture(&repository_runner_two_catalog_values());
        let first = fixture.local_env(
            "healthy",
            &[("CURIE_UPGRADE_TEST_INTERRUPT_AFTER", "apply")],
        );
        assert!(!first.status.success(), "{}", visible(&first));
        assert!(
            visible(&first).contains("interrupted after durable phase apply"),
            "{}",
            visible(&first)
        );
        assert_eq!(
            repository_runner_build_calls(&fixture).len(),
            2,
            "{:?}",
            fixture.argv()
        );
        assert_eq!(fixture.helm_upgrades().len(), 1, "{:?}", fixture.argv());
        let mut checkpoint = fixture.last_record();
        assert!(record_completed(&checkpoint, "apply"), "{checkpoint}");
        if !durable_apply {
            checkpoint["completed"]
                .as_array_mut()
                .unwrap()
                .retain(|phase| phase != "apply");
            fixture.seed_checkpoint(&checkpoint);
        }
        let calls_before_resume = fixture.argv().len();
        let resumed = fixture.local("healthy");
        assert!(resumed.status.success(), "{}", visible(&resumed));
        let body = json(&resumed);
        assert_eq!(body["resumed"], true, "{body}");
        assert_eq!(body["status"], "succeeded", "{body}");
        assert_eq!(body["canary"]["passed"], true, "{body}");
        assert_eq!(body["known_good_version"], "0.9.0", "{body}");
        assert_eq!(
            repository_runner_build_calls(&fixture).len(),
            2,
            "no rebuild after Helm served B: {:?}",
            fixture.argv()
        );
        assert_eq!(
            fixture.helm_upgrades().len(),
            if durable_apply { 1 } else { 2 },
            "{:?}",
            fixture.argv()
        );
        assert!(
            fixture.argv()[calls_before_resume..].iter().any(|call| {
                argv_starts(call, &["kubectl", "-n", "ns", "get", SANDBOX_TEMPLATES])
            }),
            "the resumed canary must check serving repository templates"
        );
        assert_ownership_released(&fixture);
    }
}

/// An operator who manages the full values document in a file passes the
/// same `--values-file` to the resume. That file still carries the old base-A
/// receipt, while Helm already serves the rebuilt receipt B. Apply is durable,
/// so the resume must neither rebuild nor reapply, and its Canary must check
/// the receipt the release actually serves.
#[test]
fn repository_runner_upgrade_resume_after_apply_with_full_values_file_passes_canary() {
    let helm = Command::new("sh")
        .args(["-c", "command -v helm"])
        .output()
        .unwrap();
    assert!(
        helm.status.success(),
        "real Helm required to parse operator values"
    );
    let helm = String::from_utf8(helm.stdout).unwrap();
    let before = repository_runner_upgrade_values();
    let fixture = repository_runner_upgrade_fixture(&before);
    let installed = repository_runner_installed_values(&fixture);
    assert_eq!(
        installed["factory"]["bindings"][0]["repos"][0]["runner"],
        before["factory"]["bindings"][0]["repos"][0]["runner"],
        "{installed}"
    );
    let file = fixture.0.path().join("operator-values.json");
    fs::write(&file, installed.to_string()).unwrap();
    let values_file = file.to_str().unwrap();

    let first = fixture.run_with_env(
        "healthy",
        "0.9.0",
        "charts/curie",
        &["--values-file", values_file],
        &[
            ("VALUES_FILES_REAL_HELM", helm.trim()),
            ("CURIE_UPGRADE_TEST_INTERRUPT_AFTER", "apply"),
        ],
    );
    assert!(!first.status.success(), "{}", visible(&first));
    assert!(
        visible(&first).contains("interrupted after durable phase apply"),
        "{}",
        visible(&first)
    );
    assert_eq!(
        repository_runner_build_calls(&fixture).len(),
        1,
        "{:?}",
        fixture.argv()
    );
    assert_eq!(fixture.helm_upgrades().len(), 1, "{:?}", fixture.argv());
    let checkpoint = fixture.last_record();
    assert!(record_completed(&checkpoint, "apply"), "{checkpoint}");
    let built_image = format!(
        "{REPOSITORY_RUNNER_IMAGE}@{}",
        repository_runner_digest('6')
    );
    let served = repository_runner_installed_values(&fixture);
    assert_eq!(
        served.pointer("/factory/bindings/0/repos/0/runner/image"),
        Some(&Value::from(built_image.clone())),
        "Helm must serve the rebuilt receipt B after the first run: {served}"
    );

    let calls_before_resume = fixture.argv().len();
    let resumed = fixture.run_with_env(
        "healthy",
        "0.9.0",
        "charts/curie",
        &["--values-file", values_file],
        &[("VALUES_FILES_REAL_HELM", helm.trim())],
    );
    assert!(resumed.status.success(), "{}", visible(&resumed));
    let body = json(&resumed);
    assert_eq!(body["resumed"], true, "{body}");
    assert_eq!(body["status"], "succeeded", "{body}");
    assert_eq!(body["canary"]["passed"], true, "{body}");
    assert!(
        !visible(&resumed).contains("but its retained runner receipt requires"),
        "Canary compared the file's stale receipt A to served receipt B: {}",
        visible(&resumed)
    );
    assert_eq!(
        repository_runner_build_calls(&fixture).len(),
        1,
        "no rebuild after Helm served B: {:?}",
        fixture.argv()
    );
    assert_eq!(
        fixture.helm_upgrades().len(),
        1,
        "a durable Apply must not be reapplied: {:?}",
        fixture.argv()
    );
    assert!(
        fixture.argv()[calls_before_resume..]
            .iter()
            .any(|call| { argv_starts(call, &["kubectl", "-n", "ns", "get", SANDBOX_TEMPLATES]) }),
        "the resumed canary must check serving repository templates"
    );
    assert_ownership_released(&fixture);
}

/// A resume after a durable Apply whose full `--values-file` drops every
/// repository `runner` block still serves rebuilt receipt B and its template:
/// the file's overlay cannot unapply them. Canary must inspect the served
/// catalog template and fail when it is missing or stale.
#[test]
fn repository_runner_upgrade_resume_with_runners_removed_from_values_file_still_checks_served_templates(
) {
    let helm = Command::new("sh")
        .args(["-c", "command -v helm"])
        .output()
        .unwrap();
    assert!(
        helm.status.success(),
        "real Helm required to parse operator values"
    );
    let helm = String::from_utf8(helm.stdout).unwrap();
    for fault in ["missing", "stale"] {
        let before = repository_runner_upgrade_values();
        let fixture = repository_runner_upgrade_fixture(&before);
        let installed = repository_runner_installed_values(&fixture);
        let file = fixture.0.path().join("operator-values.json");
        fs::write(&file, installed.to_string()).unwrap();
        let values_file = file.to_str().unwrap();

        let first = fixture.run_with_env(
            "healthy",
            "0.9.0",
            "charts/curie",
            &["--values-file", values_file],
            &[
                ("VALUES_FILES_REAL_HELM", helm.trim()),
                ("CURIE_UPGRADE_TEST_INTERRUPT_AFTER", "apply"),
            ],
        );
        assert!(!first.status.success(), "{}", visible(&first));
        assert!(
            visible(&first).contains("interrupted after durable phase apply"),
            "{}",
            visible(&first)
        );
        assert_eq!(
            repository_runner_build_calls(&fixture).len(),
            1,
            "{:?}",
            fixture.argv()
        );
        assert_eq!(fixture.helm_upgrades().len(), 1, "{:?}", fixture.argv());
        assert!(
            record_completed(&fixture.last_record(), "apply"),
            "{}",
            fixture.last_record()
        );
        let built_image = format!(
            "{REPOSITORY_RUNNER_IMAGE}@{}",
            repository_runner_digest('6')
        );
        let served = repository_runner_installed_values(&fixture);
        assert_eq!(
            served.pointer("/factory/bindings/0/repos/0/runner/image"),
            Some(&Value::from(built_image.clone())),
            "Helm must serve the rebuilt receipt B after the first run: {served}"
        );

        let mut stripped = installed.clone();
        for binding in stripped["factory"]["bindings"].as_array_mut().unwrap() {
            for repo in binding["repos"].as_array_mut().unwrap() {
                let repo = repo.as_object_mut().unwrap();
                if repo.remove("runner").is_some() {
                    repo.insert("docker".into(), serde_json::json!({"enabled": false}));
                }
            }
        }
        assert!(!stripped.to_string().contains("\"runner\""), "{stripped}");
        fs::write(&file, stripped.to_string()).unwrap();

        let resumed = fixture.run_with_env(
            "healthy",
            "0.9.0",
            "charts/curie",
            &["--values-file", values_file],
            &[
                ("VALUES_FILES_REAL_HELM", helm.trim()),
                ("UPGRADE_REPO_RUNNER_TEMPLATE_FAULT", fault),
            ],
        );
        let text = visible(&resumed);
        assert!(!resumed.status.success(), "{fault}: {text}");
        let body = json(&resumed);
        assert_eq!(body["status"], "failed", "{fault}: {body}");
        assert_eq!(body["phase"], "canary", "{fault}: {body}");
        assert_eq!(
            repository_runner_build_calls(&fixture).len(),
            1,
            "no rebuild after Helm served B: {:?}",
            fixture.argv()
        );
        assert_eq!(
            fixture.helm_upgrades().len(),
            1,
            "a durable Apply must not be reapplied: {:?}",
            fixture.argv()
        );
        assert!(text.contains(CATALOG_RUNNER_REPO), "{fault}: {text}");
        assert!(text.contains(&built_image), "{fault}: {text}");
        assert!(!record_completed(&fixture.last_record(), "commit"));
        assert_ownership_released(&fixture);
    }
}

/// The chart schema accepts any digest-pinned repository for a catalog-only
/// receipt, including a mirrored name. The rebuild still pushes to the
/// builder's own `<registry>/curie-repo-runner` under the recorded registry.
#[test]
fn repository_runner_upgrade_rebuilds_catalog_receipt_with_custom_image_name() {
    let mut before = repository_runner_upgrade_values();
    before["factory"]["bindings"][0]["repos"][0]["runner"]["image"] = Value::from(format!(
        "{REPOSITORY_RUNNER_REGISTRY}/mirrored-runner@{}",
        repository_runner_digest('a')
    ));
    let fixture = repository_runner_upgrade_fixture(&before);
    let output = fixture.local("healthy");
    assert!(output.status.success(), "{}", visible(&output));
    assert_eq!(json(&output)["status"], "succeeded", "{}", visible(&output));
    assert_eq!(
        repository_runner_build_calls(&fixture).len(),
        1,
        "{:?}",
        fixture.argv()
    );
    assert_eq!(fixture.helm_upgrades().len(), 1, "{:?}", fixture.argv());

    let applied = values_doc(&fixture.values(1));
    let receipt = &applied["factory"]["bindings"][0]["repos"][0];
    assert_eq!(receipt["path"], CATALOG_RUNNER_REPO, "{applied}");
    let image = receipt["runner"]["image"]
        .as_str()
        .expect("rebuilt receipt image");
    assert!(
        image.starts_with(&format!("{REPOSITORY_RUNNER_IMAGE}@sha256:")),
        "{applied}"
    );
    assert_eq!(
        receipt["runner"]["base"],
        index_digest(STOCK_BASE_INDEX),
        "{applied}"
    );
}

#[test]
fn repository_runner_upgrade_known_good_rerun_does_not_resolve_or_rebuild() {
    let fixture = repository_runner_upgrade_fixture(&repository_runner_upgrade_values());
    let first = fixture.local("healthy");
    assert!(first.status.success(), "{}", visible(&first));
    assert_eq!(
        repository_runner_build_calls(&fixture).len(),
        1,
        "{:?}",
        fixture.argv()
    );
    let installed = repository_runner_installed_values(&fixture);
    fs::remove_file(fixture.0.path().join("chart-values.json")).unwrap();
    let calls_before_rerun = fixture.argv().len();
    let rerun = fixture.local_env("healthy", &[("UPGRADE_REPO_RUNNER_REJECT_LOOKUP", "1")]);
    assert!(rerun.status.success(), "{}", visible(&rerun));
    let body = json(&rerun);
    assert_eq!(body["status"], "succeeded", "{body}");
    assert_eq!(body["unchanged"], true, "{body}");
    assert_eq!(body["canary"]["passed"], true, "{body}");
    assert_eq!(fixture.helm_upgrades().len(), 1, "{:?}", fixture.argv());
    let argv = fixture.argv();
    let rerun_calls = &argv[calls_before_rerun..];
    assert!(
        !rerun_calls
            .iter()
            .any(|call| argv_starts(call, &["docker"])),
        "{rerun_calls:?}"
    );
    assert!(
        !rerun_calls
            .iter()
            .any(|call| argv_starts(call, &["helm", "show", "values"])),
        "{rerun_calls:?}"
    );
    for prefix in [
        &["helm", "get", "manifest"][..],
        &["kubectl", "get", WORKLOADS][..],
        &["kubectl", "-n", "ns", "get", SANDBOX_TEMPLATES][..],
    ] {
        assert!(
            rerun_calls.iter().any(|call| argv_starts(call, prefix)),
            "{rerun_calls:?}"
        );
    }
    assert!(claim_deletes(&fixture).is_empty(), "{:?}", fixture.argv());
    let plan = body["plan"].as_array().expect("known-good plan");
    assert!(
        !plan.iter().any(|line| {
            let line = line.as_str().unwrap();
            line.contains(CATALOG_RUNNER_REPO)
                && (line.contains("build") || line.contains("rebind"))
        }),
        "{body}"
    );
    assert_eq!(
        repository_runner_installed_values(&fixture)["factory"],
        installed["factory"]
    );
    assert_ownership_released(&fixture);
}

#[test]
fn repository_runner_upgrade_missing_or_stale_template_fails_canary() {
    for fault in ["missing", "stale"] {
        let fixture = repository_runner_upgrade_fixture(&repository_runner_upgrade_values());
        let output = fixture.local_env("healthy", &[("UPGRADE_REPO_RUNNER_TEMPLATE_FAULT", fault)]);
        // Canary failures return a completed report, as in
        // canary_fails_when_a_rebound_template_drops_its_layer.
        assert_eq!(
            repository_runner_build_calls(&fixture).len(),
            1,
            "{:?}",
            fixture.argv()
        );
        assert_eq!(fixture.helm_upgrades().len(), 1, "{:?}", fixture.argv());
        let body = json(&output);
        assert_eq!(body["status"], "failed", "{body}");
        assert_eq!(body["phase"], "canary", "{body}");
        assert_eq!(body["canary"]["passed"], false, "{body}");
        assert_eq!(body["known_good_version"], "0.8.6", "{body}");
        let reason = body["fail_forward"]["reason"].as_str().unwrap();
        assert!(
            reason.contains("rel-curie-agent-acme-bot-img-666666666666-runner"),
            "{body}"
        );
        assert!(
            reason.contains(&format!(
                "{REPOSITORY_RUNNER_IMAGE}@{}",
                repository_runner_digest('6')
            )),
            "{body}"
        );
        assert!(!record_completed(&fixture.last_record(), "commit"));
        assert_ownership_released(&fixture);
    }
}

/// A fresh run that itself applied rebuilt receipt B must canary B. Here
/// another Helm invocation restores receipt A and its matching template at the
/// target chart version before Canary, so the served values and templates
/// agree on A. Comparing template A against served receipt A would pass while
/// the repository still runs on base A; Canary must check the admitted B.
#[test]
fn repository_runner_upgrade_fresh_canary_checks_the_applied_candidate_not_serving_values() {
    let before = repository_runner_upgrade_values();
    let fixture = repository_runner_upgrade_fixture(&before);
    let output = fixture.local_env("healthy", &[("UPGRADE_SERVE_RETAINED_AFTER_APPLY", "1")]);
    assert_eq!(
        repository_runner_build_calls(&fixture).len(),
        1,
        "{:?}",
        fixture.argv()
    );
    assert_eq!(fixture.helm_upgrades().len(), 1, "{:?}", fixture.argv());
    let built_image = format!(
        "{REPOSITORY_RUNNER_IMAGE}@{}",
        repository_runner_digest('6')
    );
    let applied = values_doc(&fixture.values(1));
    assert_eq!(
        applied.pointer("/factory/bindings/0/repos/0/runner/image"),
        Some(&Value::from(built_image.clone())),
        "this run must apply rebuilt receipt B: {applied}"
    );
    let readback = Command::new(fixture.0.path().join("helm"))
        .args(["get", "values", "rel", "-n", "ns", "-o", "json"])
        .env("UPGRADE_DRIVER_ROOT", fixture.0.path())
        .env("UPGRADE_DRIVER_SCENARIO", "healthy")
        .env("UPGRADE_SERVE_RETAINED_AFTER_APPLY", "1")
        .output()
        .unwrap();
    assert!(readback.status.success(), "{}", visible(&readback));
    let served = values_doc(&stdout(&readback));
    assert_eq!(
        served["factory"]["bindings"][0]["repos"][0]["runner"],
        before["factory"]["bindings"][0]["repos"][0]["runner"],
        "the release must serve the restored receipt A: {served}"
    );

    assert!(!output.status.success(), "{}", visible(&output));
    let body = json(&output);
    assert_eq!(body["status"], "failed", "{body}");
    assert_eq!(body["phase"], "canary", "{body}");
    let text = visible(&output);
    assert!(text.contains(CATALOG_RUNNER_REPO), "{text}");
    assert!(text.contains(&built_image), "{text}");
}

/// Custom receipts still coexist with ordinary agent templates. A skipped
/// Apply must obtain their installed fullname without a target chart lookup.
#[test]
fn repository_runner_upgrade_custom_only_skip_keeps_chart_default_canary_name() {
    for resumed in [false, true] {
        let registry = stock_registry(false);
        let mut values = repository_runner_upgrade_values();
        values["factory"]["bindings"][0]["repos"]
            .as_array_mut()
            .unwrap()
            .remove(0);
        values["agentSandbox"]["runnerImages"] = serde_json::json!({"dark-factory": STOCK_OLD});
        assert!(values.pointer("/fullnameOverride").is_none());
        let fixture = repository_runner_upgrade_fixture(&values);
        fixture.set_chart_values(&serde_json::json!({
            "fullnameOverride": "acme-runner",
            "agentSandbox": {"runner": {
                "image": "ghcr.io/curie-eng/curie-runner",
                "digest": index_digest(STOCK_BASE_INDEX)
            }}
        }));
        if resumed {
            fixture.seed_checkpoint(&applied_checkpoint(true));
        }
        let output = run_stock(&fixture, "resumed-applied", &registry.base_url, &[]);
        assert!(output.status.success(), "{}", visible(&output));
        let body = json(&output);
        assert_eq!(body["status"], "succeeded", "{body}");
        assert_eq!(body["canary"]["passed"], true, "{body}");
        assert_eq!(body["known_good_version"], "0.9.0", "{body}");
        if resumed {
            assert_eq!(body["resumed"], true, "{body}");
        } else {
            assert_eq!(body["unchanged"], true, "{body}");
        }
        assert!(fixture.helm_upgrades().is_empty(), "{:?}", fixture.argv());
        assert!(!fixture.issued(&["docker"]), "{:?}", fixture.argv());
        assert!(
            !fixture.issued(&["helm", "show", "values"]),
            "{:?}",
            fixture.argv()
        );
        assert!(
            fixture.issued(&["kubectl", "-n", "ns", "get", SANDBOX_TEMPLATES]),
            "{:?}",
            fixture.argv()
        );
        assert!(
            registry.recorded().is_empty(),
            "a skipped Apply must not resolve a stock layer"
        );
        assert!(claim_deletes(&fixture).is_empty(), "{:?}", fixture.argv());
        assert_eq!(
            repository_runner_installed_values(&fixture)["factory"],
            values["factory"]
        );
        assert_ownership_released(&fixture);
    }
}

#[test]
fn repository_runner_upgrade_invalid_build_inputs_refuse_before_apply() {
    for (fault, detail) in [
        ("tool", "unknown tool"),
        ("probe", "empty command"),
        ("docker", "Docker is not"),
    ] {
        let mut values = repository_runner_upgrade_values();
        let runner = &mut values["factory"]["bindings"][0]["repos"][0]["runner"];
        match fault {
            "tool" => runner["tools"] = serde_json::json!(["acme-unsupported-tool"]),
            "probe" => {
                runner["probes"] = serde_json::json!([{"name": "acme-probe", "command": []}])
            }
            "docker" => {}
            _ => unreachable!(),
        }
        let fixture = repository_runner_upgrade_fixture(&values);
        let installed_before = repository_runner_installed_values(&fixture);
        let output = if fault == "docker" {
            fs::remove_file(fixture.0.path().join("docker")).unwrap();
            let path = crate::support::executable::fixture_python_path(fixture.0.path());
            let path = path.to_str().expect("fixture PATH is utf-8").to_string();
            fixture.local_env("healthy", &[("PATH", &path)])
        } else {
            fixture.local("healthy")
        };
        assert!(!output.status.success(), "{fault}: {}", visible(&output));
        let body = json(&output);
        let error = body["error"]
            .as_str()
            .expect("Validate refusal error string");
        assert!(error.contains(detail), "{fault}: {error}");
        assert!(error.contains(CATALOG_RUNNER_REPO), "{error}");
        assert!(!fixture.issued(&["docker"]), "{:?}", fixture.argv());
        assert!(
            fixture.records().is_empty(),
            "Validate must not checkpoint phases"
        );
        assert_stock_layer_refusal_writes_only_ownership(&fixture);
        assert_eq!(
            repository_runner_installed_values(&fixture),
            installed_before
        );
    }
}

#[test]
fn repository_runner_upgrade_preserves_port_in_receipt_registry() {
    let registry = "registry.example.com:5443/acme";
    let image = format!("{registry}/curie-repo-runner");
    let mut values = repository_runner_upgrade_values();
    values["factory"]["bindings"][0]["repos"][0]["runner"]["image"] = Value::from(format!(
        "{image}:retained-tag@{}",
        repository_runner_digest('a')
    ));
    let fixture = repository_runner_upgrade_fixture(&values);
    let output = fixture.local("healthy");
    assert!(output.status.success(), "{}", visible(&output));
    assert_eq!(json(&output)["status"], "succeeded", "{}", visible(&output));
    assert_eq!(
        repository_runner_build_calls(&fixture).len(),
        1,
        "{:?}",
        fixture.argv()
    );
    assert_eq!(fixture.helm_upgrades().len(), 1, "{:?}", fixture.argv());
    let bake = values_doc(&fs::read_to_string(&fixture.captured_paths("repo-bake")[0]).unwrap());
    let tag = bake["target"]["curie-runner"]["tags"][0].as_str().unwrap();
    assert!(tag.starts_with(&format!("{image}:")), "{bake}");
    let applied = values_doc(&fixture.values(1));
    let receipt = &applied["factory"]["bindings"][0]["repos"][0]["runner"];
    assert_eq!(
        receipt["image"],
        format!("{image}@{}", repository_runner_digest('6'))
    );
    assert_eq!(receipt["base"], index_digest(STOCK_BASE_INDEX));
    assert_eq!(
        applied["factory"]["bindings"][0]["repos"][1],
        values["factory"]["bindings"][0]["repos"][1]
    );
    assert_ownership_released(&fixture);
}

/// Repeated builds may return different digests, so equal specs in one registry
/// must share one result even when a repository declaration is repeated.
#[test]
fn repository_runner_upgrade_equal_specs_share_one_receipt_and_template() {
    let mut values = repository_runner_upgrade_values();
    let duplicate = values["factory"]["bindings"][0]["repos"][0].clone();
    let mut shared = duplicate.clone();
    shared["path"] = Value::from("acme-corp/acme-shared");
    shared["alias"] = Value::from("shared");
    values["factory"]["bindings"][1]["repos"]
        .as_array_mut()
        .unwrap()
        .extend([shared, duplicate]);
    let fixture = repository_runner_upgrade_fixture(&values);
    let output = fixture.local("healthy");
    assert!(output.status.success(), "{}", visible(&output));
    let body = json(&output);
    assert_eq!(body["status"], "succeeded", "{body}");
    assert_eq!(body["canary"]["passed"], true, "{body}");
    assert_eq!(
        repository_runner_build_calls(&fixture).len(),
        1,
        "equal spec and registry must share one build: {:?}",
        fixture.argv()
    );
    assert_eq!(fixture.helm_upgrades().len(), 1, "{:?}", fixture.argv());
    let applied = values_doc(&fixture.values(1));
    let receipt = &applied["factory"]["bindings"][0]["repos"][0]["runner"];
    assert_eq!(receipt["base"], index_digest(STOCK_BASE_INDEX));
    for repo in [1, 2] {
        assert_eq!(
            applied["factory"]["bindings"][1]["repos"][repo]["runner"], *receipt,
            "{applied}"
        );
    }
    let templates = Command::new(fixture.0.path().join("kubectl"))
        .args(["-n", "ns", "get", SANDBOX_TEMPLATES, "-o", "json"])
        .env("UPGRADE_DRIVER_ROOT", fixture.0.path())
        .env("UPGRADE_DRIVER_SCENARIO", "healthy")
        .output()
        .unwrap();
    assert!(templates.status.success(), "{}", visible(&templates));
    let templates = json(&templates);
    let shared_templates: Vec<_> = templates["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|template| {
            template.pointer("/spec/podTemplate/spec/containers/0/image") == Some(&receipt["image"])
        })
        .collect();
    assert_eq!(shared_templates.len(), 1, "{templates}");
    assert_eq!(
        shared_templates[0]["metadata"]["name"],
        "rel-curie-agent-acme-bot-img-666666666666-runner"
    );
    assert_ownership_released(&fixture);
}

#[test]
fn repository_runner_upgrade_null_dockerfile_is_catalog_in_plan_and_canary() {
    let mut values = repository_runner_upgrade_values();
    values["factory"]["bindings"][0]["repos"][0]["runner"]["dockerfile"] = Value::Null;
    let dry = repository_runner_upgrade_fixture(&values);
    let output = dry.run_with("healthy", "0.9.0", "charts/curie", &["--dry-run"]);
    assert!(output.status.success(), "{}", visible(&output));
    let body = json(&output);
    assert!(
        body["plan"].as_array().unwrap().iter().any(|line| {
            let line = line.as_str().unwrap();
            line.contains(CATALOG_RUNNER_REPO) && line.contains("build catalog repository")
        }),
        "{body}"
    );
    assert!(!dry.issued(&["docker"]), "{:?}", dry.argv());
    assert!(mutating_calls(&dry).is_empty(), "{:?}", dry.argv());

    for fault in ["missing", "stale"] {
        let fixture = repository_runner_upgrade_fixture(&values);
        let output = fixture.local_env("healthy", &[("UPGRADE_REPO_RUNNER_TEMPLATE_FAULT", fault)]);
        assert_eq!(
            repository_runner_build_calls(&fixture).len(),
            1,
            "{:?}",
            fixture.argv()
        );
        assert_eq!(fixture.helm_upgrades().len(), 1, "{:?}", fixture.argv());
        let body = json(&output);
        assert_eq!(body["status"], "failed", "{body}");
        assert_eq!(body["phase"], "canary", "{body}");
        assert_eq!(body["canary"]["passed"], false, "{body}");
        assert_eq!(body["known_good_version"], "0.8.6", "{body}");
        let reason = body["fail_forward"]["reason"].as_str().unwrap();
        assert!(
            reason.contains("rel-curie-agent-acme-bot-img-666666666666-runner"),
            "{body}"
        );
        assert!(
            reason.contains(&format!(
                "{REPOSITORY_RUNNER_IMAGE}@{}",
                repository_runner_digest('6')
            )),
            "{body}"
        );
        assert!(!record_completed(&fixture.last_record(), "commit"));
        assert_ownership_released(&fixture);
    }
}

fn platform_canary_fixture(image: &str) -> Fixture {
    let fixture = Fixture::new(None);
    let objects = serde_json::json!({"items": [
        {"metadata": {"name": "rel-curie-runner", "annotations": {
            "meta.helm.sh/release-name": "rel"}, "labels": {
            "app.kubernetes.io/instance": "rel"}},
         "spec": {"podTemplate": {"metadata": {"labels": {
            "app.kubernetes.io/component": "runner-sandbox"}}, "spec": {"containers": [
            {"name": "runner", "image": "acme-runner:candidate"}],
            "initContainers": [{"name": "workspace-init", "image": "acme-runner:candidate"},
                               {"name": "attachments-init", "image": "acme-runner:candidate"},
                               {"name": "bundle-fetch", "image": "acme-fetch:stable"}]}}}},
        {"metadata": {"name": "rel-curie-agent-acme-bot-runner", "labels": {
            "app.kubernetes.io/instance": "rel", "app.kubernetes.io/managed-by": "curie-cli"}},
         "spec": {"podTemplate": {"metadata": {"labels": {
            "app.kubernetes.io/component": "runner-sandbox", "curietech.ai/agent": "acme-bot"}},
            "spec": {"containers": [{"name": "runner", "image": image}],
                     "initContainers": [{"name": "bundle-fetch", "image": "acme-fetch:stable"},
                                        {"name": "attachments-init", "image": image},
                                        {"name": "workspace-init", "image": image}]}}}}
    ]});
    fs::write(
        fixture.0.path().join("platform-canary.json"),
        objects.to_string(),
    )
    .unwrap();
    fixture
}

#[test]
fn platform_agent_template_canary_rejects_stale_image_without_layers() {
    let fixture = platform_canary_fixture("acme-runner:previous");
    let output = fixture.local("healthy");
    let body = json(&output);
    assert_eq!(body["canary"]["passed"], false, "{body}");
    assert_eq!(body["status"], "failed", "{body}");
    assert_eq!(body["phase"], "canary", "{body}");
    assert_ne!(body["known_good_version"], "0.9.0", "{body}");
    assert!(
        body["fail_forward"]["reason"]
            .as_str()
            .unwrap()
            .contains("curie cluster up"),
        "{body}"
    );
}

#[test]
fn platform_agent_template_canary_fails_closed_on_unreadable_list() {
    let fixture = platform_canary_fixture("acme-runner:candidate");
    fs::write(
        fixture.0.path().join("platform-canary.json"),
        "\"unreadable\"",
    )
    .unwrap();
    let output = fixture.local("healthy");
    let body = json(&output);
    assert_eq!(body["canary"]["passed"], false, "{body}");
    assert_eq!(body["phase"], "canary", "{body}");
    assert_ne!(body["known_good_version"], "0.9.0", "{body}");
}

#[test]
fn platform_agent_template_canary_accepts_matching_image_without_layers() {
    let fixture = platform_canary_fixture("acme-runner:candidate");
    let output = fixture.local("healthy");
    let body = json(&output);
    assert_eq!(body["status"], "succeeded", "{body}");
    assert_eq!(body["canary"]["passed"], true, "{body}");
    assert_eq!(body["known_good_version"], "0.9.0", "{body}");
}

#[test]
fn platform_agent_template_canary_rejects_stale_init_images_without_layers() {
    for index in [1, 2] {
        let fixture = platform_canary_fixture("acme-runner:candidate");
        let path = fixture.0.path().join("platform-canary.json");
        let mut objects: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        objects["items"][1]["spec"]["podTemplate"]["spec"]["initContainers"][index]["image"] =
            serde_json::json!("acme-runner:previous");
        fs::write(path, objects.to_string()).unwrap();
        let body = json(&fixture.local("healthy"));
        assert_eq!(body["canary"]["passed"], false, "{body}");
        assert_eq!(body["status"], "failed", "{body}");
        assert_eq!(body["phase"], "canary", "{body}");
        assert_ne!(body["known_good_version"], "0.9.0", "{body}");
    }
}

fn runner_reconciliation_fixture(image: &str, target: &str) -> Fixture {
    let fixture = platform_canary_fixture(image);
    let path = fixture.0.path().join("platform-canary.json");
    let mut objects: Value = serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
    objects["items"][1]["metadata"]["resourceVersion"] = serde_json::json!("17");
    for kind in ["containers", "initContainers"] {
        for container in objects["items"][0]["spec"]["podTemplate"]["spec"][kind]
            .as_array_mut()
            .unwrap()
        {
            if container["image"] == "acme-runner:candidate" {
                container["image"] = serde_json::json!(target);
            }
        }
    }
    fs::remove_file(path).unwrap();
    fs::write(
        fixture.0.path().join("runner-reconcile.json"),
        objects.to_string(),
    )
    .unwrap();
    fixture
}

fn runner_template_patches(fixture: &Fixture) -> Vec<Vec<String>> {
    fixture
        .argv()
        .into_iter()
        .filter(|call| {
            argv_starts(
                call,
                &[
                    "kubectl",
                    "-n",
                    "ns",
                    "patch",
                    "sandboxtemplates.extensions.agents.x-k8s.io",
                ],
            )
        })
        .collect()
}

#[test]
fn platform_agent_template_canary_reconciliation_patches_images_with_resource_version_and_skips_matching(
) {
    for image in ["acme-runner:previous", "acme-runner:candidate"] {
        let fixture = runner_reconciliation_fixture(image, "acme-runner:candidate");
        let body = json(&fixture.local("healthy"));
        assert_eq!(body["status"], "succeeded", "{body}");
        let patches = runner_template_patches(&fixture);
        if image == "acme-runner:candidate" {
            assert!(patches.is_empty(), "{patches:?}");
            continue;
        }
        assert_eq!(patches.len(), 1, "{patches:?}");
        assert_eq!(
            &patches[0][..8],
            &[
                "kubectl",
                "-n",
                "ns",
                "patch",
                "sandboxtemplates.extensions.agents.x-k8s.io",
                "rel-curie-agent-acme-bot-runner",
                "--type=json",
                "-p"
            ]
        );
        let patch: Value = serde_json::from_str(&patches[0][8]).unwrap();
        assert_eq!(
            patch,
            serde_json::json!([
                {"op":"test","path":"/metadata/resourceVersion","value":"17"},
                {"op":"replace","path":"/spec/podTemplate/spec/containers/0/image","value":"acme-runner:candidate"},
                {"op":"replace","path":"/spec/podTemplate/spec/initContainers/1/image","value":"acme-runner:candidate"},
                {"op":"replace","path":"/spec/podTemplate/spec/initContainers/2/image","value":"acme-runner:candidate"}
            ])
        );
    }
}

#[test]
fn platform_agent_template_canary_rollback_reconciles_to_the_restored_runner() {
    let fixture = runner_reconciliation_fixture("acme-runner:candidate", "acme-runner:previous");
    fs::write(fixture.0.path().join("runner-rollback"), "").unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_curie"))
        .args([
            "--json",
            "cluster",
            "rollback",
            "--namespace",
            "ns",
            "--release",
            "rel",
            "--yes",
            "--live-schema-revision",
            "0039",
        ])
        .env(
            "PATH",
            crate::support::executable::isolated_fixture_path(fixture.0.path()),
        )
        .env("KUBECONFIG", fixture.0.path().join("kubeconfig"))
        .env("UPGRADE_DRIVER_ROOT", fixture.0.path())
        .env("UPGRADE_DRIVER_SCENARIO", "healthy")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let patches = runner_template_patches(&fixture);
    assert_eq!(patches.len(), 1, "{patches:?}");
    let patch: Value = serde_json::from_str(&patches[0][8]).unwrap();
    assert_eq!(
        patch[0],
        serde_json::json!({"op":"test","path":"/metadata/resourceVersion","value":"17"})
    );
    assert!(patch.as_array().unwrap()[1..]
        .iter()
        .all(|operation| operation["value"] == "acme-runner:previous"));
    let templates: Value = serde_json::from_str(
        &fs::read_to_string(fixture.0.path().join("runner-reconcile.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(
        templates["items"][1]["spec"]["podTemplate"]["spec"]["initContainers"][2]["image"],
        "acme-runner:previous"
    );
    let calls = fixture.argv();
    let rollback = calls
        .iter()
        .position(|call| argv_starts(call, &["helm", "rollback"]))
        .unwrap();
    let patch = calls
        .iter()
        .position(|call| {
            argv_starts(
                call,
                &[
                    "kubectl",
                    "-n",
                    "ns",
                    "patch",
                    "sandboxtemplates.extensions.agents.x-k8s.io",
                ],
            )
        })
        .unwrap();
    assert!(rollback < patch);
}

const PIN_OLD: &str = "ghcr.io/curie-eng/curie-api@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const PIN_NEW: &str = "ghcr.io/curie-eng/curie-api@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

fn image_pins(fixture: &Fixture, requested: &str, installed: &str, running: &str) {
    fs::write(
        fixture.0.path().join("image-pins.json"),
        serde_json::json!({
            "requested_image": requested,
            "installed_image": installed,
            "running_image": running,
        })
        .to_string(),
    )
    .unwrap();
}

fn prerelease_recovery(fixture: &Fixture, refusal: &str) -> (Value, Vec<String>) {
    let helm = Command::new("sh")
        .args(["-c", "command -v helm"])
        .output()
        .unwrap();
    assert!(
        helm.status.success(),
        "real Helm required for chart packaging"
    );
    let helm = String::from_utf8(helm.stdout).unwrap();
    let registry = support::oci_registry_stub::OciRegistryStub::start(vec![(
        support::oci_registry_stub::RUNNER_REPO.into(),
        "0.9.0".into(),
        support::oci_registry_stub::INDEX_MEDIA_TYPE.into(),
        STOCK_BASE_INDEX.as_bytes().to_vec(),
    )]);
    let runner_image = registry.image(support::oci_registry_stub::RUNNER_REPO);
    let runner_values = serde_json::json!({"agentSandbox": {
        "runner": {"image": runner_image, "tag": "", "digest": ""},
        "runnerImages": {"acme-bot": LAYER_BOT}
    }});
    fixture.set_retained(&serde_json::json!({
        "connectorCaller": {"existingSecret": "acme-caller-pair"},
        "agentSandbox": runner_values["agentSandbox"]
    }));
    let chart = fixture.0.path().join("chart");
    fs::create_dir(&chart).unwrap();
    fs::write(
        chart.join("Chart.yaml"),
        "apiVersion: v2\nname: curie\nversion: 0.9.0\nappVersion: 0.9.0\n",
    )
    .unwrap();
    let chart_values = serde_json::json!({"agentSandbox": {"runner":
        runner_values["agentSandbox"]["runner"]
    }});
    fs::write(chart.join("values.yaml"), chart_values.to_string()).unwrap();
    fs::create_dir(chart.join("templates")).unwrap();
    fs::write(
        chart.join("templates/_helpers.tpl"),
        include_str!("../../charts/curie/templates/_helpers.tpl"),
    )
    .unwrap();
    fs::write(
        chart.join("templates/runner.yaml"),
        r#"apiVersion: v1
kind: Pod
metadata:
  name: runner
spec:
  containers:
    - name: runner
      image: {{ include "curie.image" (dict "repository" .Values.agentSandbox.runner.image "tag" .Values.agentSandbox.runner.tag "digest" .Values.agentSandbox.runner.digest "defaultTag" .Chart.AppVersion) | quote }}
"#,
    ).unwrap();
    let package = refusal
        .split('`')
        .find(|command| command.starts_with("helm package "))
        .expect("refusal supplies a packaging command");
    let package = package
        .replacen("helm ", "\"$RECOVERY_HELM\" ", 1)
        .replace("'<chart-directory>'", "\"$RECOVERY_CHART\"");
    let output = Command::new("sh")
        .args(["-c", &package])
        .current_dir(fixture.0.path())
        .env("RECOVERY_HELM", helm.trim())
        .env("RECOVERY_CHART", &chart)
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", visible(&output));
    let upgrade = refusal
        .split('`')
        .find(|command| command.starts_with("curie cluster upgrade "))
        .expect("refusal supplies an upgrade command");
    let version = upgrade
        .split("--to ")
        .nth(1)
        .unwrap()
        .split_whitespace()
        .next()
        .unwrap();
    assert_eq!(version, "0.9.0-pins.1");
    let packaged = fixture.0.path().join(format!("curie-{version}.tgz"));
    let metadata = Command::new(helm.trim())
        .args(["show", "chart"])
        .arg(&packaged)
        .output()
        .unwrap();
    assert!(metadata.status.success(), "{}", visible(&metadata));
    let metadata: Value = serde_norway::from_slice(&metadata.stdout).unwrap();
    assert_eq!(metadata["version"], version);
    assert_eq!(
        metadata["appVersion"], "0.9.0",
        "recovery must preserve image-tag defaults"
    );
    fs::write(
        fixture.0.path().join("image-pins.json"),
        serde_json::json!({
            "requested_image": PIN_NEW,
            "installed_image": PIN_OLD,
            "running_image": PIN_NEW,
            "before": "0.9.0",
            "served_before": "0.9.0",
            "after": version,
            "target": version,
            "app_version": "0.9.0",
        })
        .to_string(),
    )
    .unwrap();
    let upgrade = upgrade.replacen("curie ", "\"$RECOVERY_CURIE\" --json ", 1);
    let output = Command::new("sh")
        .args(["-c", &format!("{upgrade} --yes")])
        .current_dir(fixture.0.path())
        .env("RECOVERY_CURIE", env!("CARGO_BIN_EXE_curie"))
        .env(
            "PATH",
            crate::support::executable::isolated_fixture_path(fixture.0.path()),
        )
        .env("KUBECONFIG", fixture.0.path().join("kubeconfig"))
        .env("UPGRADE_DRIVER_ROOT", fixture.0.path())
        .env("UPGRADE_DRIVER_SCENARIO", "healthy")
        .env("UPGRADE_DRIVER_REAL_HELM", helm.trim())
        .output()
        .unwrap();
    let body = json(&output);
    assert!(output.status.success(), "{body}");
    assert_eq!(body["convergence"]["exact"], true, "{body}");
    assert_eq!(fixture.helm_upgrades().len(), 1);
    let applied: Value = serde_json::from_str(&fixture.values(1)).unwrap();
    let values = fixture.0.path().join("rendered-values.json");
    fs::write(&values, serde_json::to_vec(&applied).unwrap()).unwrap();
    let rendered = Command::new(helm.trim())
        .args(["template", "rel"])
        .arg(&packaged)
        .arg("-f")
        .arg(&values)
        .output()
        .unwrap();
    assert!(rendered.status.success(), "{}", visible(&rendered));
    let pod: Value = serde_norway::from_slice(&rendered.stdout).unwrap();
    assert_eq!(
        pod["spec"]["containers"][0]["image"],
        format!("{runner_image}:0.9.0")
    );
    (
        applied,
        registry.recorded().into_iter().map(|r| r.path).collect(),
    )
}

#[test]
fn same_version_chart_digest_difference_refuses() {
    for extra in [vec![], vec!["--dry-run"]] {
        let fixture = Fixture::new(None);
        image_pins(&fixture, PIN_NEW, PIN_OLD, PIN_OLD);
        let output = fixture.run_with("resumed-applied", "0.9.0", "charts/curie", &extra);
        assert_eq!(
            output.status.code(),
            Some(1),
            "{}",
            String::from_utf8_lossy(&output.stdout)
        );
        let body = json(&output);
        let text = body.to_string();
        assert!(
            text.contains("same-version") && text.contains(PIN_NEW) && text.contains(PIN_OLD),
            "{body}"
        );
        assert!(text.contains("distinct chart version"), "{body}");
        assert!(fixture.helm_upgrades().is_empty());
        if extra.is_empty() {
            let (applied, registry_paths) =
                prerelease_recovery(&fixture, body["error"].as_str().unwrap());
            assert_eq!(
                applied["agentSandbox"]["runnerImages"]["acme-bot"], LAYER_BOT,
                "recovery must preserve the retained runner binding: {applied}"
            );
            assert!(
                !registry_paths
                    .iter()
                    .any(|path| path.contains("0.9.0-pins.1")),
                "{registry_paths:?}"
            );
        }
        if !extra.is_empty() {
            assert!(
                body["plan"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|line| line.as_str().unwrap().contains("refusal at validate")),
                "{body}"
            );
            assert!(
                !body["plan"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|line| { line.as_str().unwrap().contains("re-verify it") }),
                "a refusing plan must not promise convergence, canary or commit: {body}"
            );
        }
    }
}

#[test]
fn same_version_identical_chart_pins_remain_noop() {
    let fixture = Fixture::new(None);
    image_pins(&fixture, PIN_NEW, PIN_NEW, PIN_NEW);
    let output = fixture.local("resumed-applied");
    let body = json(&output);
    assert!(output.status.success(), "{body}");
    assert_eq!(body["unchanged"], true, "{body}");
    assert_eq!(body["convergence"]["images"], true, "{body}");
    assert!(fixture.helm_upgrades().is_empty());
}

#[test]
fn convergence_checks_requested_chart_pins() {
    for (running, scenario, success) in
        [(PIN_OLD, "stale-images", false), (PIN_NEW, "healthy", true)]
    {
        let fixture = Fixture::new(None);
        image_pins(&fixture, PIN_NEW, PIN_OLD, running);
        let output = fixture.local(scenario);
        let body = json(&output);
        assert_eq!(output.status.success(), success, "{body}");
        if !success {
            assert_eq!(output.status.code(), Some(1), "{body}");
            assert_eq!(body["phase"], "converge", "{body}");
        }
        assert_eq!(body["convergence"]["images"], success, "{body}");
        assert_eq!(body["convergence"]["exact"], success, "{body}");
        assert_eq!(fixture.helm_upgrades().len(), 1);
    }
}

#[test]
fn same_version_values_image_change_reports_bounded_recovery() {
    let helm = Command::new("sh")
        .args(["-c", "command -v helm"])
        .output()
        .unwrap();
    assert!(
        helm.status.success(),
        "real Helm required to parse operator values"
    );
    let helm = String::from_utf8(helm.stdout).unwrap();
    for dry in [false, true] {
        let fixture = Fixture::new(None);
        fs::write(
            fixture.0.path().join("image-pins.json"),
            serde_json::json!({
                "requested_image": PIN_OLD,
                "installed_image": PIN_OLD,
                "running_image": PIN_OLD,
                "extra_containers": 5,
            })
            .to_string(),
        )
        .unwrap();
        let values = fixture.0.path().join("operator-values.json");
        fs::write(
            &values,
            serde_json::json!({"api": {"image": {
                "digest": PIN_NEW.split_once('@').unwrap().1
            }}})
            .to_string(),
        )
        .unwrap();
        let mut flags = vec!["--values-file", values.to_str().unwrap()];
        if dry {
            flags.push("--dry-run");
        }
        let output = fixture.run_with_env(
            "resumed-applied",
            "0.9.0",
            "charts/curie",
            &flags,
            &[("VALUES_FILES_REAL_HELM", helm.trim())],
        );
        assert_eq!(output.status.code(), Some(1), "{}", visible(&output));
        let body = json(&output);
        let refusal = if dry {
            plan_line(&body, "refusal at validate:")
        } else {
            body["error"].as_str().unwrap().to_owned()
        };
        assert!(
            refusal.contains("requested render (chart plus values)"),
            "{refusal}"
        );
        assert!(refusal.contains("installed release"), "{refusal}");
        assert!(
            refusal.contains("differing containers: 6 (showing 3)"),
            "{refusal}"
        );
        assert_eq!(refusal.matches(": installed ").count(), 3, "{refusal}");
        assert!(!refusal.contains("containers/sidecar2"), "{refusal}");
        assert!(
            refusal.contains(PIN_OLD) && refusal.contains(PIN_NEW),
            "{refusal}"
        );
        assert!(
            refusal.contains("helm package '<chart-directory>' --version 0.9.0-pins.1"),
            "{refusal}"
        );
        assert!(refusal.contains("curie cluster upgrade --to 0.9.0-pins.1 --release rel --namespace ns --chart ./curie-0.9.0-pins.1.tgz"), "{refusal}");
        assert!(
            refusal.contains("drop the image change from --values-file"),
            "{refusal}"
        );
        assert!(fixture.helm_upgrades().is_empty());
    }
}

#[test]
fn same_version_values_non_image_change_remains_noop() {
    let helm = Command::new("sh")
        .args(["-c", "command -v helm"])
        .output()
        .unwrap();
    assert!(
        helm.status.success(),
        "real Helm required to parse operator values"
    );
    let helm = String::from_utf8(helm.stdout).unwrap();
    let fixture = Fixture::new(None);
    image_pins(&fixture, PIN_NEW, PIN_NEW, PIN_NEW);
    let values = fixture.0.path().join("operator-values.json");
    fs::write(&values, "{\"worker\":{\"deliveryBudgetSeconds\":777}}").unwrap();
    let output = fixture.run_with_env(
        "resumed-applied",
        "0.9.0",
        "charts/curie",
        &["--values-file", values.to_str().unwrap()],
        &[("VALUES_FILES_REAL_HELM", helm.trim())],
    );
    let body = json(&output);
    assert!(output.status.success(), "{body}");
    assert_eq!(body["unchanged"], true, "{body}");
    assert!(
        body["plan"]
            .as_array()
            .unwrap()
            .iter()
            .any(|line| line.as_str().unwrap().contains("re-verify it")),
        "{body}"
    );
    assert!(fixture.helm_upgrades().is_empty());
}
