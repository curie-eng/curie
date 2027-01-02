//! Fast subprocess tests for `curie factory quickstart --local` (ADR 0314).
//!
//! Exercises flag parsing, conflict guards, GitHub App registration output,
//! PEM/App-ID validation, and `--dry-run` plans without starting Docker or
//! contacting GitHub.
//!
//! Tests in this file:
//!
//! 1. `local_registration_phase_prints_url_and_local_rerun_steps` —
//!    Omitting `--app-id` / `--private-key-file` with `--local` returns JSON
//!    phase `register` with `context: "local"` and a `--local` rerun command
//!    carrying optional flags (`--agent`, `--label`, `--observability`, `--build`).
//!
//! 2. `local_dry_run_with_valid_pem_emits_full_local_plan_without_secrets` —
//!    Passing `--local --dry-run` with a valid PEM key emits the ordered
//!    preflight, PEM volume seed, `curie local up --minimal`, `local deploy`,
//!    `local surfaces`, and `local publication-policy --policy auto` plan
//!    without leaking PEM bytes.
//!
//! 3. `local_flag_conflicts_and_requires_guards_fail_with_usage_error` —
//!    Combining `--local` with `--cluster-provider`, `--context`, or `--chart`,
//!    or passing `--observability` / `--build` without `--local`, exits 2.
//!
//! 4. `local_rejects_non_github_forge_non_numeric_app_id_and_bad_pem` —
//!    Passing a non-GitHub forge, non-numeric `--app-id`, or non-PEM key file
//!    with `--local` fails closed before invoking Docker or GitHub.
//!
//! The rest run the whole setup against a `docker` stub that records what each
//! compose child was given, a fake GitHub and a fake platform API.

use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use serde_json::{json, Value};

use crate::support::{executable, serve, MockServer, Request, Response};

fn curie_bin() -> &'static str {
    env!("CARGO_BIN_EXE_curie")
}

fn temp_file(name: &str, contents: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "curie-quickstart-local-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    ));
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join(name);
    fs::write(&path, contents).unwrap();
    path
}

fn fake_pem() -> String {
    let kind = "RSA PRIVATE KEY";
    format!(
        "-----BEGIN {kind}-----\nMIIBOgIBAAJBALeFakeKeyMaterialForLocalDryRunTestOnly\n-----END {kind}-----\n"
    )
}

#[test]
fn local_registration_phase_prints_url_and_local_rerun_steps() {
    let output = Command::new(curie_bin())
        .args([
            "factory",
            "quickstart",
            "--local",
            "--repo",
            "acme-corp/acme-bot",
            "--agent",
            "custom-factory",
            "--label",
            "acme-trigger",
            "--observability",
            "--build",
            "--json",
        ])
        .output()
        .expect("run curie");
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let body: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("stdout must be JSON");
    assert_eq!(body["phase"], "register");
    assert_eq!(body["context"], "local");
    let url = body["github_app_registration_url"].as_str().unwrap_or("");
    assert!(url.starts_with("https://github.com/settings/apps/new?"));
    let steps = body["steps"].as_array().expect("steps array");
    let rerun = steps
        .iter()
        .filter_map(|v| v.as_str())
        .find(|line| line.starts_with("Rerun:"))
        .expect("rerun step");
    assert!(rerun.contains("--local"));
    assert!(rerun.contains("--repo acme-corp/acme-bot"));
    assert!(rerun.contains("--agent custom-factory"));
    assert!(rerun.contains("--label acme-trigger"));
    assert!(rerun.contains("--observability"));
    assert!(rerun.contains("--build"));
}

#[test]
fn local_dry_run_with_valid_pem_emits_full_local_plan_without_secrets() {
    let pem_path = temp_file("app.pem", &fake_pem());
    let output = Command::new(curie_bin())
        .args([
            "factory",
            "quickstart",
            "--local",
            "--repo",
            "acme-corp/acme-bot",
            "--app-id",
            "123456",
            "--private-key-file",
            pem_path.to_str().unwrap(),
            "--observability",
            "--build",
            "--dry-run",
            "--json",
        ])
        .output()
        .expect("run curie");
    let _ = fs::remove_dir_all(pem_path.parent().unwrap());
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        !stdout.contains("MIIBOgIBAAJBALeFakeKeyMaterial"),
        "PEM content must never appear in dry-run output"
    );
    let body: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("stdout must be JSON");
    let lines: Vec<&str> = body["plan"]
        .as_array()
        .expect("plan array")
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert!(lines
        .iter()
        .any(|l| l.contains("seed GitHub App PEM into Docker volume")));
    assert!(lines
        .iter()
        .any(|l| l.contains("curie local up --minimal --observability --build")));
    assert!(lines
        .iter()
        .any(|l| l.contains("curie local deploy --plugin-dir")));
    assert!(lines
        .iter()
        .any(|l| l.contains("curie local surfaces dark-factory --add github=acme-corp/acme-bot")));
    assert!(lines
        .iter()
        .any(|l| l.contains("curie local publication-policy dark-factory --policy auto")));
}

#[test]
fn local_flag_conflicts_and_requires_guards_fail_with_usage_error() {
    let invalid_cases: &[&[&str]] = &[
        &[
            "factory",
            "quickstart",
            "--local",
            "--cluster-provider",
            "k3d",
            "--repo",
            "acme-corp/acme-bot",
        ],
        &[
            "factory",
            "quickstart",
            "--local",
            "--context",
            "<context>",
            "--repo",
            "acme-corp/acme-bot",
        ],
        &[
            "factory",
            "quickstart",
            "--observability",
            "--repo",
            "acme-corp/acme-bot",
        ],
        &[
            "factory",
            "quickstart",
            "--build",
            "--repo",
            "acme-corp/acme-bot",
        ],
    ];
    for args in invalid_cases {
        let output = Command::new(curie_bin())
            .args(*args)
            .output()
            .expect("run curie");
        assert!(
            !output.status.success(),
            "expected failure for args: {args:?}"
        );
    }
}

#[test]
fn local_rejects_non_github_forge_non_numeric_app_id_and_bad_pem() {
    // Non-GitHub forge rejected with --local.
    let gitlab = Command::new(curie_bin())
        .args([
            "factory",
            "quickstart",
            "--local",
            "--code-host",
            "gitlab",
            "--tracker",
            "gitlab",
            "--repo",
            "acme-corp/acme-bot",
        ])
        .output()
        .expect("run curie");
    assert!(!gitlab.status.success());
    let stderr = String::from_utf8_lossy(&gitlab.stderr);
    assert!(stderr.contains("GitHub only"), "stderr: {stderr}");

    // Non-numeric app_id rejected.
    let pem_path = temp_file("valid.pem", &fake_pem());
    let bad_app = Command::new(curie_bin())
        .args([
            "factory",
            "quickstart",
            "--local",
            "--repo",
            "acme-corp/acme-bot",
            "--app-id",
            "not-a-number",
            "--private-key-file",
            pem_path.to_str().unwrap(),
            "--dry-run",
        ])
        .output()
        .expect("run curie");
    let _ = fs::remove_dir_all(pem_path.parent().unwrap());
    assert!(!bad_app.status.success());
    assert!(String::from_utf8_lossy(&bad_app.stderr).contains("numeric"));

    // Non-PEM private key file rejected.
    let bad_pem = temp_file("bad.pem", "not a pem file\n");
    let bad_pem_out = Command::new(curie_bin())
        .args([
            "factory",
            "quickstart",
            "--local",
            "--repo",
            "acme-corp/acme-bot",
            "--app-id",
            "123456",
            "--private-key-file",
            bad_pem.to_str().unwrap(),
            "--dry-run",
        ])
        .output()
        .expect("run curie");
    let _ = fs::remove_dir_all(bad_pem.parent().unwrap());
    assert!(!bad_pem_out.status.success());
    assert!(String::from_utf8_lossy(&bad_pem_out.stderr).contains("valid PEM"));
}

/// Volumes are lines of `$STATE/volumes`, and the content of the one under test
/// is `$STATE/volume`, where the real helper scripts run. Every compose child
/// appends one JSON line of the variables under test to `$STATE/compose`.
const DOCKER: &str = r#"#!/usr/bin/env python3
import json, os, shutil, subprocess, sys
state, args = os.environ["STATE"], sys.argv[1:]
volumes = os.path.join(state, "volumes")
def known():
    return open(volumes).read().split() if os.path.exists(volumes) else []
if args[:2] == ["volume", "inspect"]:
    if args[2] in known():
        sys.exit(0)
    sys.exit("Error: no such volume: " + args[2])
if args[:2] == ["volume", "create"]:
    open(volumes, "a").write(args[-1] + "\n")
elif args[0] == "run" and "cat >" in args[-1] and os.environ.get("KEY_WRITE_FAILS"):
    sys.exit("no space left on device")
elif args[0] == "run":
    os.makedirs(os.path.join(state, "volume"), exist_ok=True)
    script = args[-1].replace("/mnt", os.path.join(state, "volume")).replace("chown 1000:1000", "true")
    sys.exit(subprocess.run(["/bin/sh", "-c", script]).returncode)
elif args[0] == "compose" and "config" in args:
    print(open(os.path.join(state, "config.json")).read())
elif args[0] == "compose":
    names = ["FACTORY_ENABLED", "CURIE_FORGES", "GITHUB_REPO_ALLOWLIST", "GITHUB_APP_PRIVATE_KEY",
             "GITHUB_APP_PRIVATE_KEY_FILE", "CURIE_DELIVERY_BUDGET_S", "CURIE_RUNNER_TOTAL_TIMEOUT_S"]
    line = {"args": args, "env": {name: os.environ.get(name, "") for name in names}}
    open(os.path.join(state, "compose"), "a").write(json.dumps(line) + "\n")
    if "up" in args and line["env"]["FACTORY_ENABLED"] and os.environ.get("START_FAILS"):
        sys.exit("dependency failed to start: container acme-dev-worker-1 is unhealthy")
    if "down" in args and "-v" in args and os.path.exists(volumes):
        os.remove(volumes)
        shutil.rmtree(os.path.join(state, "volume"))
"#;
const KEY: &str = "volume/.curie-factory-github-app.pem";

/// The agents the fake platform holds, by name, each with its budget.
type Agents = Arc<Mutex<BTreeMap<String, Value>>>;

fn platform(request: &Request, agents: &Agents) -> Response {
    let path = request.path.split('?').next().unwrap();
    let parts: Vec<&str> = path.trim_matches('/').split('/').collect();
    let body: Value = serde_json::from_slice(&request.body).unwrap_or_default();
    let mut agents = agents.lock().unwrap();
    let shown = |agent: &Value| {
        let mut agent = agent.clone();
        agent.as_object_mut().unwrap().remove("budget");
        agent
    };
    let answer = match (request.method.as_str(), parts.as_slice()) {
        ("GET", ["agents"]) => agents.values().map(shown).collect(),
        ("POST", ["agents"]) => {
            let name = body["name"].as_str().unwrap().to_string();
            let agent = json!({
                "id": name, "name": name, "channels": [body["channel"]],
                "created_at": "2027-01-02T00:00:00Z", "memory": false, "memory_writes": true,
                "publication_policy": "approve", "execution_deadline_seconds": null,
                "budget": {"max_usd_per_day": null, "max_output_tokens_per_run": null},
            });
            agents.insert(name, agent.clone());
            return Response::json(201, &shown(&agent).to_string());
        }
        ("GET", ["agents", id]) => shown(&agents[*id]),
        ("PATCH", ["agents", id]) => {
            let agent = agents.get_mut(*id).unwrap();
            agent
                .as_object_mut()
                .unwrap()
                .extend(body.as_object().unwrap().clone());
            shown(agent)
        }
        ("GET", ["agents", id, "budget"]) => agents[*id]["budget"].clone(),
        ("PATCH", ["agents", id, "budget"]) => {
            let budget = &mut agents.get_mut(*id).unwrap()["budget"];
            budget
                .as_object_mut()
                .unwrap()
                .extend(body.as_object().unwrap().clone());
            budget.clone()
        }
        ("DELETE", ["agents", id, "channels"]) => {
            let agent = agents.get_mut(*id).unwrap();
            let query = request.path.replace("%2F", "/");
            agent["channels"].as_array_mut().unwrap().retain(|channel| {
                let address = channel["address"].as_str().unwrap();
                !query.contains(&format!("address={address}"))
            });
            shown(agent)
        }
        ("PUT", ["agents", id, "budget"]) => {
            agents.get_mut(*id).unwrap()["budget"] = body.clone();
            body
        }
        ("DELETE", ["agents", id]) => {
            agents.remove(*id).unwrap();
            json!(null)
        }
        ("POST", ["agents", id, "channels"]) => {
            let agent = agents.get_mut(*id).unwrap();
            agent["channels"].as_array_mut().unwrap().push(body);
            shown(agent)
        }
        ("POST", ["agents", id, "versions"]) => {
            json!({"id": "v1", "agent_id": id, "version_label": "v1", "created_by": "test",
                   "created_at": "2027-01-02T00:00:00Z"})
        }
        ("PUT", ["agents", _, "versions", _, "bundle"]) => {
            json!({"version_id": "v1", "bundle_ref": "b", "bundle_sha256": "s", "size_bytes": 1})
        }
        ("GET", ["agents", _, "versions", _, "connectors"]) => {
            json!({"manifests": [], "owned_secret_name": "", "owned_secret_keys": [],
                   "mcp_entries": {}, "version_id": "v1", "triggers": []})
        }
        ("GET", ["deployments"]) => json!([]),
        ("POST", ["deployments"]) => {
            json!({"id": "d1", "agent_id": "a", "version_id": "v1", "environment": "prod",
                   "workspace_enabled": false, "status": "active",
                   "deployed_at": "2027-01-02T00:00:00Z"})
        }
        _ => return Response::json(404, r#"{"detail":"not found"}"#),
    };
    Response::json(200, &answer.to_string())
}

fn github(request: &Request) -> Response {
    let path = request.path.split('?').next().unwrap();
    let id: u32 = path
        .split('/')
        .skip(2)
        .take(2)
        .flat_map(str::bytes)
        .fold(7, |id, byte| id.wrapping_mul(31).wrapping_add(byte.into()));
    match (request.method.as_str(), path) {
        ("GET", "/app") => Response::json(200, r#"{"id":123456,"slug":"acme-factory"}"#),
        ("POST", "/app/installations/42/access_tokens") => {
            Response::json(201, r#"{"token":"ghs_fixture"}"#)
        }
        ("GET", path) if path.ends_with("/installation") => Response::json(200, r#"{"id":42}"#),
        ("GET", path) if path.starts_with("/repos/") => {
            Response::json(200, &json!({ "id": id }).to_string())
        }
        ("POST", path) if path.ends_with("/labels") => Response::json(201, "{}"),
        _ => Response::json(404, "{}"),
    }
}

/// An isolated stack, project `acme-dev`, whose API is the fake platform.
struct Stack {
    dir: tempfile::TempDir,
    agents: Agents,
    /// How many requests the API answers with 503 first, like a stopped stack.
    down: Arc<AtomicUsize>,
    github: MockServer,
    platform: MockServer,
}

impl Stack {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir(dir.path().join("bin")).unwrap();
        executable::install_in(&dir.path().join("bin"), "docker", DOCKER);
        let bundle = dir.path().join("bundle");
        fs::create_dir_all(bundle.join(".claude-plugin")).unwrap();
        fs::write(
            bundle.join(".claude-plugin/plugin.json"),
            r#"{"name":"dark-factory","version":"0.1.0"}"#,
        )
        .unwrap();
        fs::write(dir.path().join("override.yaml"), "services: {}\n").unwrap();
        let agents = Agents::default();
        let held = agents.clone();
        let down = Arc::new(AtomicUsize::new(0));
        let waiting = down.clone();
        // The key `local up` makes for the stack on its first start.
        let keys = dir.path().join("config/local/acme-dev.json");
        let platform = serve(move |request| {
            let stored = fs::read_to_string(&keys).unwrap_or_default();
            let stored: Value = serde_json::from_str(&stored).unwrap_or_default();
            if stored["api_key"].as_str() != request.header("x-api-key") {
                return Response::json(401, r#"{"detail":"missing or invalid API key"}"#);
            }
            let take = |left: usize| left.checked_sub(1);
            if waiting
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, take)
                .is_ok()
            {
                return Response::json(503, "{}");
            }
            platform(request, &held)
        });
        let gateway = "http://localhost:18081";
        let config = json!({
            "services": {
                "curie-worker": {"environment": {
                    "DATABASE_URL": "postgresql://127.0.0.1:35432/postgres",
                    "VALKEY_HOST": "127.0.0.1", "VALKEY_PORT": "36379",
                    "S3_ENDPOINT_URL": "http://127.0.0.1:39000",
                    "CURIE_API_URL": platform.base_url,
                    "CURIE_DOCKER_NETWORK": "acme-dev_runner",
                    "CURIE_CHANNEL_GATEWAY_URL": gateway,
                }},
                "curie-api": {"environment": {"CURIE_CHANNEL_GATEWAY_URL": gateway}},
                "curie-channel-gateway": {"environment": {
                    "CURIE_CHANNEL_GATEWAY_PORT": "18081",
                    "SLACK_API_BASE_URL": "http://localhost:18155/api/",
                }},
            },
            "networks": {"curie_runner": {"name": "acme-dev_runner"}},
        });
        fs::write(dir.path().join("config.json"), config.to_string()).unwrap();
        let stack = Self {
            agents,
            down,
            github: serve(github),
            platform,
            dir,
        };
        stack.new_key();
        stack
    }

    /// Put a fresh App key where `quickstart` reads it, and return it.
    fn new_key(&self) -> String {
        let key = Command::new("openssl")
            .args(["genrsa", "2048"])
            .output()
            .unwrap();
        fs::write(self.dir.path().join("app.pem"), &key.stdout).unwrap();
        String::from_utf8(key.stdout).unwrap()
    }

    fn read(&self, name: &str) -> String {
        fs::read_to_string(self.dir.path().join(name)).unwrap_or_default()
    }

    fn curie(&self, args: &[&str]) -> Command {
        let mut paths = vec![self.dir.path().join("bin")];
        paths.extend(std::env::split_paths(
            &std::env::var_os("PATH").unwrap_or_default(),
        ));
        let mut cmd = Command::new(curie_bin());
        cmd.args(args)
            .current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/.."))
            .env("PATH", std::env::join_paths(paths).unwrap())
            .env("STATE", self.dir.path())
            .env("HOME", self.dir.path())
            .env("CURIE_CONFIG_DIR", self.dir.path().join("config"))
            .env("CURIE_GITHUB_API_URL", &self.github.base_url)
            .env("CURIE_API_URL", &self.platform.base_url)
            .env("CURIE_CREDENTIALS", "sk-ant-fixture");
        let root = concat!(env!("CARGO_MANIFEST_DIR"), "/../compose.dev.yaml");
        cmd.env("COMPOSE_PROJECT_NAME", "acme-dev")
            .env(
                "COMPOSE_FILE",
                format!("{root}:{}", self.dir.path().join("override.yaml").display()),
            )
            .env("VALKEY_HOST", "127.0.0.1")
            .env("VALKEY_PORT", "36379")
            .env("S3_ENDPOINT_URL", "http://127.0.0.1:39000")
            .env("CURIE_DOCKER_NETWORK", "acme-dev_runner")
            .env("CURIE_LOCAL_STUB_PORT", "18155")
            .env("CURIE_LOCAL_GATEWAY_PORT", "18081")
            .env("CURIE_LOCAL_POSTGRES_HOST", "127.0.0.1")
            .env("CURIE_LOCAL_POSTGRES_PORT", "35432")
            .env("CURIE_LOCAL_IMAGE_TAG", "acme-dev");
        for name in [
            "CURIE_API_KEY",
            "CURIE_FORGES",
            "CURIE_HOOK_CLAIM_LEASE_S",
            "CURIE_OBJECT_STORE",
            "CURIE_MODEL",
            "CURIE_DELIVERY_BUDGET_S",
            "CURIE_RUNNER_TOTAL_TIMEOUT_S",
            "GITHUB_APP_PRIVATE_KEY",
        ] {
            cmd.env_remove(name);
        }
        cmd
    }

    fn quickstart_command(&self, repo: &str, app_id: &str, extra: &[&str]) -> Command {
        let mut cmd = self.curie(&["--json", "factory", "quickstart", "--local", "--repo", repo]);
        cmd.args(["--app-id", app_id, "--private-key-file"])
            .arg(self.dir.path().join("app.pem"))
            .arg("--plugin-dir")
            .arg(self.dir.path().join("bundle"))
            .args(extra);
        cmd
    }

    fn quickstart(&self, repo: &str, app_id: &str, extra: &[&str]) -> Output {
        self.quickstart_command(repo, app_id, extra)
            .output()
            .unwrap()
    }

    /// The saved settings and the key: what an error must leave as it was.
    fn kept(&self) -> [String; 2] {
        [self.read(SETTINGS), self.read(KEY)]
    }

    fn ready(&self, repo: &str, extra: &[&str]) -> Value {
        let output = self.quickstart(repo, "123456", extra);
        assert!(output.status.success(), "{}", text(&output));
        serde_json::from_slice(&output.stdout).unwrap()
    }

    /// Make the bundle one that is read, but that the deploy refuses.
    fn refuse_deploy(&self) {
        let connectors = self.dir.path().join("bundle/connectors.yaml");
        fs::write(connectors, "connectors: [not a map]\n").unwrap();
    }

    fn agent(&self, name: &str) -> Value {
        self.agents.lock().unwrap()[name].clone()
    }

    /// The environment of each compose child since the last call.
    fn composed(&self) -> Vec<Value> {
        let log = self.dir.path().join("compose");
        let raw = fs::read_to_string(&log).unwrap_or_default();
        let _ = fs::remove_file(&log);
        raw.lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }
}

const SETTINGS: &str = "config/local/acme-dev.factory.json";

fn text(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned() + &String::from_utf8_lossy(&output.stderr)
}

#[test]
fn local_limits_are_set_on_the_agent_and_a_rerun_keeps_them() {
    let stack = Stack::new();
    let flags = [
        "--budget",
        "2",
        "--output-tokens",
        "10000",
        "--execution-deadline",
        "1800",
    ];
    for extra in [&flags[..], &[]] {
        let shown = stack.ready("acme-corp/one", extra);
        assert_eq!(shown["budget_usd"], 2.0, "{extra:?} {shown}");
        assert_eq!(shown["output_tokens_per_run"], 10_000, "{extra:?} {shown}");
        assert_eq!(
            shown["execution_deadline_seconds"], 1800,
            "{extra:?} {shown}"
        );
        let agent = stack.agent("dark-factory");
        assert_eq!(agent["budget"]["max_usd_per_day"], 2.0, "{agent}");
        assert_eq!(agent["budget"]["max_output_tokens_per_run"], 10_000);
        assert_eq!(agent["execution_deadline_seconds"], 1800);
        assert_eq!(agent["publication_policy"], "auto");
    }
    // The stack's own ceiling leaves room for every agent's deadline.
    let env = &stack.composed()[0]["env"];
    assert_eq!(env["CURIE_DELIVERY_BUDGET_S"], "10800");
    assert_eq!(env["CURIE_RUNNER_TOTAL_TIMEOUT_S"], "10800");

    let defaults = stack.ready(
        "acme-corp/one",
        &["--agent", "second", "--label", "second-label"],
    );
    assert_eq!(defaults["budget_usd"], 25.0, "{defaults}");
    assert_eq!(defaults["output_tokens_per_run"], 500_000);
    assert_eq!(defaults["execution_deadline_seconds"], 10_800);
    assert_eq!(
        stack.agent("second")["budget"]["max_output_tokens_per_run"],
        500_000
    );
    assert_eq!(
        stack.agent("dark-factory")["budget"]["max_usd_per_day"],
        2.0
    );
}

#[test]
fn local_second_repository_joins_the_first_and_another_app_is_refused() {
    let stack = Stack::new();
    stack.ready("acme-corp/one", &[]);
    let shown = stack.ready("acme-corp/two", &["--agent", "second"]);
    assert_eq!(
        shown["github_app"]["repos"],
        json!(["acme-corp/one", "acme-corp/two"])
    );
    let env = stack.composed().pop().unwrap()["env"].clone();
    assert_eq!(
        env["GITHUB_REPO_ALLOWLIST"],
        r#"["acme-corp/one","acme-corp/two"]"#
    );
    let forges: Value = serde_json::from_str(env["CURIE_FORGES"].as_str().unwrap()).unwrap();
    assert_eq!(forges["bindings"].as_array().unwrap().len(), 2);

    let kept = stack.kept();
    stack.new_key();
    let refused = stack.quickstart("acme-corp/two", "999", &[]);
    assert_eq!(refused.status.code(), Some(2), "{}", text(&refused));
    assert!(text(&refused).contains("123456"), "{}", text(&refused));
    assert!(stack.composed().is_empty(), "the stack was restarted");
    assert_eq!(stack.kept(), kept);
}

#[test]
fn local_factory_survives_every_restart_and_a_wipe_removes_it() {
    let stack = Stack::new();
    let plain_up = |stack: &Stack| {
        let output = stack.curie(&["local", "up", "--minimal"]).output().unwrap();
        assert!(output.status.success(), "{}", text(&output));
        stack.composed().pop().unwrap()["env"].clone()
    };
    assert_eq!(plain_up(&stack)["FACTORY_ENABLED"], "");

    stack.ready("acme-corp/one", &[]);
    assert_eq!(stack.read(KEY), stack.read("app.pem"));
    let first = stack.composed().pop().unwrap()["env"].clone();
    assert_eq!(first["FACTORY_ENABLED"], "true");
    assert_eq!(first["GITHUB_APP_PRIVATE_KEY"], "", "the key is in a file");

    for args in [
        &["local", "down"][..],
        &["local", "up", "--minimal"],
        &["local", "rebuild", "curie-api"],
        &["local", "comms", "--slack", "--disconnect"],
    ] {
        let output = stack
            .curie(args)
            .env("GITHUB_APP_PRIVATE_KEY", "another-key")
            .output()
            .unwrap();
        assert!(output.status.success(), "{args:?} {}", text(&output));
        for child in stack.composed() {
            let verbs = child["args"].as_array().unwrap();
            if verbs.contains(&json!("up")) {
                assert_eq!(child["env"], first, "{args:?}");
            }
        }
    }
    // The saved file names the key's path and never holds the key.
    let body = stack.read(SETTINGS);
    assert!(!body.contains("PRIVATE KEY"), "{body}");

    let output = stack
        .curie(&["local", "down", "--wipe", "--yes"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", text(&output));
    assert_eq!(stack.kept(), ["", ""]);
    assert_eq!(plain_up(&stack)["FACTORY_ENABLED"], "");
}

#[test]
fn local_settings_without_their_key_are_dropped_with_a_warning() {
    // The volume is gone, or it was made again without the key.
    for lost in ["volumes", KEY] {
        let stack = Stack::new();
        stack.ready("acme-corp/one", &[]);
        stack.composed();
        fs::remove_file(stack.dir.path().join(lost)).unwrap();
        let output = stack.curie(&["local", "up", "--minimal"]).output().unwrap();
        let shown = text(&output);
        assert!(output.status.success(), "{lost}: {shown}");
        assert!(
            shown.contains("factory quickstart --local"),
            "{lost}: {shown}"
        );
        assert_eq!(stack.composed()[0]["env"]["FACTORY_ENABLED"], "", "{lost}");
        assert_eq!(stack.read(SETTINGS), "", "{lost}");
    }
}

#[test]
fn local_refuses_an_api_that_is_not_the_local_stack() {
    let stack = Stack::new();
    let output = stack
        .quickstart_command("acme-corp/one", "123456", &[])
        .env_remove("COMPOSE_PROJECT_NAME")
        .env_remove("COMPOSE_FILE")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2), "{}", text(&output));
    assert!(text(&output).contains("CURIE_API_URL"), "{}", text(&output));
    assert!(stack.platform.recorded().is_empty());
    assert!(stack.github.recorded().is_empty());
    assert_eq!(stack.read(KEY), "");
}

#[test]
fn local_run_limits_of_the_shell_are_completed_or_refused_before_any_change() {
    let stack = Stack::new();
    let run = |vars: &[(&str, &str)]| {
        stack
            .quickstart_command("acme-corp/one", "123456", &[])
            .envs(vars.iter().copied())
            .output()
            .unwrap()
    };
    const BUDGET: &str = "CURIE_DELIVERY_BUDGET_S";
    const REQUEST: &str = "CURIE_RUNNER_TOTAL_TIMEOUT_S";
    const LEASE: &str = "CURIE_HOOK_CLAIM_LEASE_S";
    for (vars, named) in [
        (&[(BUDGET, "900")][..], BUDGET),
        (&[(REQUEST, "900")], REQUEST),
        (&[(BUDGET, "11000"), (REQUEST, "12000")], REQUEST),
        (&[(LEASE, "900")], LEASE),
        (&[(LEASE, "")], LEASE),
        (&[(BUDGET, "30")], BUDGET),
    ] {
        let output = run(vars);
        assert_eq!(output.status.code(), Some(2), "{vars:?} {}", text(&output));
        assert!(text(&output).contains(named), "{vars:?} {}", text(&output));
        assert_eq!(stack.kept(), ["", ""], "{vars:?}");
        assert!(stack.composed().is_empty(), "{vars:?}");
        assert!(stack.github.recorded().is_empty(), "{vars:?}");
    }
    for (vars, seconds) in [
        (&[(BUDGET, "11000")][..], "11000"),
        (&[(REQUEST, "12000")], "12000"),
    ] {
        let output = run(vars);
        assert!(output.status.success(), "{vars:?} {}", text(&output));
        let env = stack.composed().pop().unwrap()["env"].clone();
        assert_eq!(env[BUDGET], seconds, "{vars:?}");
        assert_eq!(env[REQUEST], seconds, "{vars:?}");
    }
    // A later start says the same instead of stopping the API.
    let output = stack
        .curie(&["local", "up", "--minimal"])
        .env(LEASE, "900")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2), "{}", text(&output));
    assert!(text(&output).contains(LEASE), "{}", text(&output));
    assert!(stack.composed().is_empty());
}

#[test]
fn local_bindings_of_similar_repository_names_stay_apart() {
    let stack = Stack::new();
    stack.ready("acme-tools/widgets", &[]);
    stack.ready("Acme/tools-widgets", &["--agent", "second"]);
    let env = stack.composed().pop().unwrap()["env"].clone();
    let forges: Value = serde_json::from_str(env["CURIE_FORGES"].as_str().unwrap()).unwrap();
    let names: Vec<&str> = forges["bindings"]
        .as_array()
        .unwrap()
        .iter()
        .map(|binding| binding["name"].as_str().unwrap())
        .collect();
    assert_eq!(names.len(), 2);
    assert_ne!(names[0], names[1]);
    // The API takes lowercase names only.
    assert!(names.iter().all(|name| name.to_lowercase() == *name));
}

/// An error in any step leaves the factory that works as it was.
#[test]
fn local_errors_put_the_working_factory_back() {
    let stack = Stack::new();
    stack.ready("acme-corp/one", &[]);
    let kept = stack.kept();
    let first = stack.composed().pop().unwrap()["env"].clone();
    stack.new_key();
    let both = "acme-corp/one,acme-corp/two";

    // The API is up: a conflict is found before anything changes.
    let refused = stack.quickstart(both, "123456", &["--agent", "second"]);
    assert_eq!(refused.status.code(), Some(2), "{}", text(&refused));
    assert_eq!(stack.kept(), kept);
    assert!(stack.composed().is_empty(), "the stack was restarted");

    // The API was down: the conflict is found after the start.
    stack.down.store(1, Ordering::SeqCst);
    let refused = stack.quickstart(both, "123456", &["--agent", "second"]);
    assert_eq!(refused.status.code(), Some(2), "{}", text(&refused));
    assert!(
        text(&refused).contains("dark-factory"),
        "{}",
        text(&refused)
    );
    assert_eq!(stack.kept(), kept);
    assert_eq!(stack.composed().pop().unwrap()["env"], first);

    // The new key cannot be written.
    let failed = stack
        .quickstart_command("acme-corp/two", "123456", &["--agent", "second"])
        .env("KEY_WRITE_FAILS", "1")
        .output()
        .unwrap();
    assert!(text(&failed).contains("no space left"), "{}", text(&failed));
    assert_eq!(stack.kept(), kept);
    assert!(stack.composed().is_empty(), "the stack was restarted");

    // A bundle the deploy refuses: the agent of this run goes away again.
    stack.refuse_deploy();
    let failed = stack.quickstart("acme-corp/two", "123456", &["--agent", "second"]);
    assert!(!failed.status.success(), "{}", text(&failed));
    assert_eq!(stack.kept(), kept);
    assert_eq!(stack.composed().pop().unwrap()["env"], first);
    assert!(!stack.agents.lock().unwrap().contains_key("second"));

    // A bundle without a readable manifest stops the run before any change.
    let plugin = stack.dir.path().join("bundle/.claude-plugin/plugin.json");
    fs::write(&plugin, "not json").unwrap();
    let failed = stack.quickstart("acme-corp/two", "123456", &["--agent", "second"]);
    assert!(!failed.status.success(), "{}", text(&failed));
    assert_eq!(stack.kept(), kept);
    assert!(stack.composed().is_empty(), "the stack was restarted");
}

/// An agent that publishes only after a person approves must not publish on its
/// own because a run for it failed.
#[test]
fn local_errors_put_the_agent_back() {
    let stack = Stack::new();
    stack.ready("acme-corp/one", &["--budget", "7"]);
    {
        let mut agents = stack.agents.lock().unwrap();
        let agent = agents.get_mut("dark-factory").unwrap();
        agent["publication_policy"] = json!("approve");
        agent["execution_deadline_seconds"] = json!(600);
    }
    let before = stack.agent("dark-factory");
    stack.refuse_deploy();
    let extra = ["--budget", "100", "--execution-deadline", "7200"];
    let failed = stack.quickstart("acme-corp/one,acme-corp/two", "123456", &extra);
    assert!(!failed.status.success(), "{}", text(&failed));
    let after = stack.agent("dark-factory");
    assert_eq!(after["channels"], before["channels"]);
    for field in ["publication_policy", "execution_deadline_seconds"] {
        assert_eq!(after[field], before[field], "{field}");
    }
    for limit in ["max_usd_per_day", "max_output_tokens_per_run"] {
        assert_eq!(after["budget"][limit], before["budget"][limit], "{limit}");
    }
}

/// The deadline that counts is the one the agent has, not the default one.
#[test]
fn local_run_limits_are_checked_against_the_deadline_the_agent_keeps() {
    let stack = Stack::new();
    stack.ready("acme-corp/one", &["--execution-deadline", "21600"]);
    let kept = stack.kept();
    stack.composed();
    let run = |seconds: &str| {
        stack
            .quickstart_command("acme-corp/one", "123456", &[])
            .env("CURIE_RUNNER_TOTAL_TIMEOUT_S", seconds)
            .output()
            .unwrap()
    };
    let refused = run("10800");
    assert_eq!(refused.status.code(), Some(2), "{}", text(&refused));
    assert!(stack.composed().is_empty());
    // A stack that is down shows the deadline only after the start.
    stack.down.store(1, Ordering::SeqCst);
    let refused = run("10800");
    assert_eq!(refused.status.code(), Some(2), "{}", text(&refused));
    assert!(text(&refused).contains("21600"), "{}", text(&refused));
    assert_eq!(stack.kept(), kept);
    assert!(!stack.composed().is_empty(), "the stack was never started");
    // A shorter deadline needs no more than itself.
    stack
        .agents
        .lock()
        .unwrap()
        .get_mut("dark-factory")
        .unwrap()["execution_deadline_seconds"] = json!(600);
    for down in [0, 1] {
        stack.down.store(down, Ordering::SeqCst);
        let accepted = run("900");
        assert!(accepted.status.success(), "{down} {}", text(&accepted));
    }
}

/// Containers of a start that failed still hold the new settings.
#[test]
fn local_a_start_that_fails_leaves_no_container_on_the_removed_key() {
    let stack = Stack::new();
    let failed = stack
        .quickstart_command("acme-corp/one", "123456", &[])
        .env("START_FAILS", "1")
        .output()
        .unwrap();
    assert!(text(&failed).contains("unhealthy"), "{}", text(&failed));
    assert_eq!(stack.kept(), ["", ""]);
    let last = stack.composed().pop().unwrap();
    assert_eq!(last["env"]["FACTORY_ENABLED"], "");
}

#[test]
fn local_first_setup_that_fails_leaves_no_factory() {
    let stack = Stack::new();
    stack.refuse_deploy();
    let failed = stack.quickstart("acme-corp/one", "123456", &[]);
    assert!(!failed.status.success(), "{}", text(&failed));
    assert_eq!(stack.kept(), ["", ""]);
    assert_eq!(
        stack.composed().pop().unwrap()["env"]["FACTORY_ENABLED"],
        ""
    );
}

#[test]
fn local_limits_no_agent_can_have_are_refused_before_any_change() {
    let stack = Stack::new();
    for extra in [
        ["--execution-deadline", "50000"],
        ["--budget", "0"],
        ["--output-tokens", "0"],
    ] {
        let output = stack.quickstart("acme-corp/one", "123456", &extra);
        assert_eq!(output.status.code(), Some(2), "{extra:?} {}", text(&output));
        assert!(text(&output).contains(extra[0]), "{}", text(&output));
        assert!(stack.composed().is_empty(), "{extra:?}");
    }
}

#[test]
fn local_label_conflicts_are_errors() {
    let stack = Stack::new();
    stack.ready("acme-corp/one", &["--label", "old-label"]);
    // This agent already listens to another label there.
    let own = stack.quickstart("acme-corp/one", "123456", &["--label", "new-label"]);
    assert!(!own.status.success(), "{}", text(&own));
    assert!(text(&own).contains("old-label"), "{}", text(&own));
    assert!(
        text(&own).contains("curie local surfaces"),
        "{}",
        text(&own)
    );
    // Another agent already listens to this label there.
    let other = stack.quickstart(
        "acme-corp/one",
        "123456",
        &["--label", "old-label", "--agent", "second"],
    );
    assert!(!other.status.success(), "{}", text(&other));
    assert!(text(&other).contains("dark-factory"), "{}", text(&other));
    assert!(!stack.agents.lock().unwrap().contains_key("second"));
}
