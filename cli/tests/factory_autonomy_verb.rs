//! Integration: the `factory-autonomy` verb at BOTH tiers.
//!
//! These tests drive the BUILT BINARY against an in-process fake of the
//! platform API's `/agents/{id}/factory-autonomy` routes. The fake keeps one
//! policy with a version and compares `expected_version` the way the API
//! does, so the tests cover the clap surface, the exact request bodies, the
//! read-first version, dry runs that never write, the stale-write exit code
//! and report, the refusal codes, and the `--json` result validated against
//! the committed `cli/schema/factory-autonomy.schema.json`.

use crate::support;

use std::process::Command;
use std::sync::{Arc, Mutex};
use support::{serve, MockServer, Response};

const AGENT_ID: &str = "66666666-6666-6666-6666-666666666666";
const AGENT_NAME: &str = "acme-factory";
const TIERS: [&str; 2] = ["local", "cluster"];
const CONFLICT_EXIT: i32 = curie::exit::ExitClass::Conflict as i32;

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_curie")
}

/// The fake's stored policy.
#[derive(Clone)]
struct State {
    version: i64,
    default: u8,
    default_by: Option<&'static str>,
    /// The one enrolled workflow's override, `None` when nothing is enrolled.
    workflow: Option<serde_json::Value>,
}

fn levels() -> serde_json::Value {
    serde_json::json!([
        {"level": 0, "name": "Off", "description": "Leave this workflow's signals alone."},
        {"level": 1, "name": "Supervised", "description": "Investigate and show a plan."},
        {"level": 2, "name": "Guided", "description": "Make implementation-detail decisions."},
        {"level": 3, "name": "Trusted", "description": "Also decide structure within one service."},
        {"level": 4, "name": "Autonomous", "description": "Also decide known shared service contracts."},
    ])
}

fn readback(state: &State) -> serde_json::Value {
    let workflows = match &state.workflow {
        None => serde_json::json!([]),
        Some(value) => {
            let (effective, source) = match value.as_u64() {
                Some(level) => (level, "override"),
                None => (u64::from(state.default), "default"),
            };
            serde_json::json!([{
                "repository": {"kind": "github", "host": "github.com", "project_id": "4242", "path": "acme/app"},
                "workflow_id": 77,
                "override": value,
                "effective": {"level": effective, "source": source},
                "enrolled_at": "2026-12-01T10:00:00Z",
                "updated_by": {"id": "principal:1", "login": "Ada Operator"},
                "updated_at": "2026-12-02T11:00:00Z",
            }])
        }
    };
    serde_json::json!({
        "version": state.version,
        "default": {
            "level": state.default,
            "updated_by": state.default_by.map(|login| serde_json::json!({"id": "platform-key", "login": login})),
            "updated_at": state.default_by.map(|_| "2026-12-02T09:00:00Z"),
        },
        "workflows": workflows,
        "levels": levels(),
        "always_ask": "Architectural and unknown scope always ask, even at Autonomous.",
    })
}

fn refusal(status: u16, code: &str) -> Response {
    Response::json(
        status,
        &serde_json::json!({"detail": {"code": code, "message": "refused"}}).to_string(),
    )
}

/// A fake API holding one factory policy.
fn api(initial: State) -> (MockServer, Arc<Mutex<State>>) {
    let stored = Arc::new(Mutex::new(initial));
    let state = Arc::clone(&stored);
    let base = format!("/agents/{AGENT_ID}/factory-autonomy");
    let server = serve(move |req| {
        let (method, path) = (req.method.as_str(), req.path.as_str());
        let mut state = state.lock().unwrap();
        if method == "GET" && path == "/agents" {
            return Response::json(
                200,
                &serde_json::json!([{"id": AGENT_ID, "name": AGENT_NAME, "channels": [], "memory": false}])
                    .to_string(),
            );
        }
        if !path.starts_with(&base) {
            return refusal(404, "factory_not_found");
        }
        let body: serde_json::Value = if req.body.is_empty() {
            serde_json::Value::Null
        } else {
            serde_json::from_slice(&req.body).expect("the body is JSON")
        };
        let stale = |state: &State, body: &serde_json::Value| {
            (body["expected_version"].as_i64() != Some(state.version)).then(|| {
                Response::json(
                    409,
                    &serde_json::json!({"detail": {
                        "code": "policy_version_conflict",
                        "current_version": state.version,
                        "current": readback(state),
                    }})
                    .to_string(),
                )
            })
        };
        match (method, &path[base.len()..]) {
            ("GET", "") => Response::json(200, &readback(&state).to_string()),
            ("PUT", "/default") => {
                if let Some(conflict) = stale(&state, &body) {
                    return conflict;
                }
                let level = body["level"].as_u64().expect("a level") as u8;
                if level != state.default {
                    state.default = level;
                    state.default_by = Some("platform key");
                    state.version += 1;
                }
                Response::json(200, &readback(&state).to_string())
            }
            ("PUT", "/workflow") => {
                if state.workflow.is_none() || body["workflow_id"] != 77 {
                    return refusal(404, "workflow_not_enrolled");
                }
                if let Some(conflict) = stale(&state, &body) {
                    return conflict;
                }
                if state.workflow.as_ref() != Some(&body["override"]) {
                    state.workflow = Some(body["override"].clone());
                    state.version += 1;
                }
                Response::json(200, &readback(&state).to_string())
            }
            ("POST", "/workflows") => {
                if body["repository"]["kind"] == "unbound" {
                    return refusal(422, "repository_not_bound");
                }
                if state.workflow.is_some() {
                    if body["workflow_id"] == 77 {
                        return Response::json(200, &readback(&state).to_string());
                    }
                    return refusal(409, "pilot_workflow_already_enrolled");
                }
                state.workflow = Some(serde_json::json!(3));
                state.version += 1;
                Response::json(201, &readback(&state).to_string())
            }
            _ => Response::json(405, r#"{"detail":"unexpected request"}"#),
        }
    });
    (server, stored)
}

fn enrolled(version: i64, override_value: serde_json::Value) -> State {
    State {
        version,
        default: 2,
        default_by: None,
        workflow: Some(override_value),
    }
}

struct Run {
    code: i32,
    stdout: String,
    stderr: String,
}

impl Run {
    fn output(&self) -> String {
        format!("{}{}", self.stdout, self.stderr)
    }

    fn json(&self) -> serde_json::Value {
        let value: serde_json::Value = serde_json::from_str(&self.stdout)
            .unwrap_or_else(|e| panic!("one JSON object on stdout ({e}): {}", self.output()));
        let validator = jsonschema::validator_for(
            &serde_json::from_str(include_str!("../schema/factory-autonomy.schema.json"))
                .expect("factory-autonomy.schema.json parses"),
        )
        .expect("schema compiles");
        let errors: Vec<String> = validator
            .iter_errors(&value)
            .map(|e| e.to_string())
            .collect();
        assert!(
            errors.is_empty(),
            "violates its schema: {errors:?}\n{value}"
        );
        value
    }
}

fn invoke(tier: &str, base_url: &str, extra: &[&str]) -> Run {
    let mut argv = vec![tier, "factory-autonomy"];
    argv.extend_from_slice(extra);
    argv.extend_from_slice(&["--api-url", base_url, "--api-key", "k"]);
    let output = Command::new(bin())
        .args(&argv)
        .env_remove("CURIE_API_URL")
        .env_remove("CURIE_API_KEY")
        .env_remove("CURIE_NAMESPACE")
        .env("KUBECONFIG", "/nonexistent/curie-test-kubeconfig")
        .output()
        .unwrap_or_else(|e| panic!("run curie {}: {e}", argv.join(" ")));
    Run {
        code: output.status.code().unwrap_or(-1),
        stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
    }
}

/// Every request that is not a read.
fn writes(server: &MockServer) -> Vec<(String, String, serde_json::Value)> {
    server
        .recorded()
        .into_iter()
        .filter(|r| r.method != "GET")
        .map(|r| {
            let body = serde_json::from_slice(&r.body).expect("the body is JSON");
            (r.method, r.path, body)
        })
        .collect()
}

const WORKFLOW: [&str; 8] = [
    "--repository-kind",
    "github",
    "--repository-host",
    "github.com",
    "--repository-id",
    "4242",
    "--workflow-id",
    "77",
];

fn with_workflow<'a>(extra: &[&'a str]) -> Vec<&'a str> {
    let mut argv = vec!["--agent", AGENT_ID];
    argv.extend_from_slice(&WORKFLOW);
    argv.extend_from_slice(extra);
    argv
}

#[test]
fn read_reports_levels_sources_and_actors_at_both_tiers() {
    for tier in TIERS {
        let (server, _) = api(enrolled(3, serde_json::json!("inherit")));
        let run = invoke(tier, &server.base_url, &["--agent", AGENT_ID, "--json"]);
        assert_eq!(run.code, 0, "{tier}: {}", run.output());
        let value = run.json();
        assert_eq!(value["action"], "read");
        assert_eq!(value["changed"], false);
        assert_eq!(value["agent_id"], AGENT_ID);
        assert_eq!(value["policy"]["version"], 3);
        assert_eq!(value["policy"]["workflows"][0]["override"], "inherit");
        assert_eq!(
            value["policy"]["workflows"][0]["effective"]["source"],
            "default"
        );
        assert!(writes(&server).is_empty(), "{tier}: a read writes nothing");

        let (server, _) = api(enrolled(3, serde_json::json!(4)));
        let human = invoke(tier, &server.base_url, &["--agent", AGENT_ID]);
        assert_eq!(human.code, 0, "{tier}: {}", human.output());
        for expected in [
            "policy version 3",
            "Factory default: Guided (2), never set",
            "Make implementation-detail decisions.",
            "acme/app #77 (github github.com, project 4242)",
            "Effective: Autonomous (4), explicit override",
            "Changed by Ada Operator at 2026-12-02T11:00:00Z",
            "0 Off: Leave this workflow's signals alone.",
            "always ask, even at Autonomous",
        ] {
            assert!(
                human.stdout.contains(expected),
                "{tier}: missing {expected:?}:\n{}",
                human.output()
            );
        }
    }
}

#[test]
fn a_local_endpoint_never_goes_through_a_system_proxy() {
    // The unspecified address reaches this machine's listener, so the CLI's
    // shared client treats it as local and bypasses any configured proxy.
    // A client of its own that bypassed only loopback names would hand the
    // request, and its `X-API-Key`, to the proxy instead.
    let proxy = serve(|_| Response::json(502, r#"{"detail":"proxied"}"#));
    for tier in TIERS {
        let (server, _) = api(enrolled(3, serde_json::json!("inherit")));
        let local = server.base_url.replace("127.0.0.1", "0.0.0.0");
        let mut argv = vec![tier, "factory-autonomy", "--agent", AGENT_ID, "--json"];
        argv.extend_from_slice(&["--api-url", &local, "--api-key", "k"]);
        let output = Command::new(bin())
            .args(&argv)
            .env_remove("CURIE_API_URL")
            .env_remove("CURIE_API_KEY")
            .env_remove("CURIE_NAMESPACE")
            .env_remove("NO_PROXY")
            .env_remove("no_proxy")
            .env("HTTP_PROXY", &proxy.base_url)
            .env("http_proxy", &proxy.base_url)
            .env("ALL_PROXY", &proxy.base_url)
            .env("KUBECONFIG", "/nonexistent/curie-test-kubeconfig")
            .output()
            .expect("run curie");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert_eq!(
            output.status.code(),
            Some(0),
            "{tier}: {stdout}{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            server.recorded().iter().any(|r| r.method == "GET"),
            "{tier}: the read reached the API directly"
        );
    }
    assert!(
        proxy.recorded().is_empty(),
        "the proxy saw a local request: {:?}",
        proxy
            .recorded()
            .iter()
            .map(|r| (r.method.clone(), r.path.clone()))
            .collect::<Vec<_>>()
    );
}

#[test]
fn read_resolves_an_agent_name_through_the_agent_list() {
    let (server, _) = api(enrolled(1, serde_json::json!("inherit")));
    let run = invoke(
        "local",
        &server.base_url,
        &["--agent", AGENT_NAME, "--json"],
    );
    assert_eq!(run.code, 0, "{}", run.output());
    assert_eq!(run.json()["agent_id"], AGENT_ID);
}

#[test]
fn set_default_sends_the_version_it_read_at_both_tiers() {
    for tier in TIERS {
        let (server, stored) = api(enrolled(3, serde_json::json!("inherit")));
        let run = invoke(
            tier,
            &server.base_url,
            &["--agent", AGENT_ID, "--default", "trusted", "--json"],
        );
        assert_eq!(run.code, 0, "{tier}: {}", run.output());
        let sent = writes(&server);
        assert_eq!(sent.len(), 1, "{tier}: one write: {sent:?}");
        assert_eq!(sent[0].0, "PUT");
        assert_eq!(
            sent[0].1,
            format!("/agents/{AGENT_ID}/factory-autonomy/default")
        );
        assert_eq!(
            sent[0].2,
            serde_json::json!({"level": 3, "expected_version": 3})
        );
        let value = run.json();
        assert_eq!(value["action"], "set_default");
        assert_eq!(value["changed"], true);
        assert_eq!(value["policy"]["default"]["level"], 3);
        assert_eq!(value["policy"]["version"], 4);
        // The inheriting workflow follows the new default.
        assert_eq!(value["policy"]["workflows"][0]["effective"]["level"], 3);
        assert_eq!(stored.lock().unwrap().default, 3);
    }
}

#[test]
fn set_default_sends_an_explicit_expected_version_and_a_number() {
    let (server, _) = api(enrolled(5, serde_json::json!("inherit")));
    let run = invoke(
        "cluster",
        &server.base_url,
        &[
            "--agent",
            AGENT_ID,
            "--default",
            "0",
            "--expected-version",
            "5",
        ],
    );
    assert_eq!(run.code, 0, "{}", run.output());
    assert_eq!(
        writes(&server)[0].2,
        serde_json::json!({"level": 0, "expected_version": 5})
    );
    assert!(
        run.stdout
            .contains("Factory default is now Off (0) (policy version 6)"),
        "{}",
        run.output()
    );
}

#[test]
fn set_default_to_the_current_level_reports_no_change() {
    let (server, _) = api(enrolled(5, serde_json::json!("inherit")));
    let run = invoke(
        "local",
        &server.base_url,
        &["--agent", AGENT_ID, "--default", "guided", "--json"],
    );
    assert_eq!(run.code, 0, "{}", run.output());
    assert_eq!(run.json()["changed"], false);
}

#[test]
fn set_override_sends_the_workflow_identity_at_both_tiers() {
    for tier in TIERS {
        let (server, _) = api(enrolled(2, serde_json::json!("inherit")));
        let run = invoke(
            tier,
            &server.base_url,
            &with_workflow(&["--override", "autonomous", "--json"]),
        );
        assert_eq!(run.code, 0, "{tier}: {}", run.output());
        let sent = writes(&server);
        assert_eq!(sent.len(), 1, "{tier}: {sent:?}");
        assert_eq!(
            sent[0].1,
            format!("/agents/{AGENT_ID}/factory-autonomy/workflow")
        );
        assert_eq!(
            sent[0].2,
            serde_json::json!({
                "repository": {"kind": "github", "host": "github.com", "project_id": "4242"},
                "workflow_id": 77,
                "override": 4,
                "expected_version": 2,
            })
        );
        let value = run.json();
        assert_eq!(value["action"], "set_override");
        assert_eq!(value["policy"]["workflows"][0]["effective"]["level"], 4);
        assert_eq!(
            value["policy"]["workflows"][0]["effective"]["source"],
            "override"
        );

        let (server, _) = api(enrolled(4, serde_json::json!(4)));
        let restore = invoke(
            tier,
            &server.base_url,
            &with_workflow(&["--override", "inherit"]),
        );
        assert_eq!(restore.code, 0, "{tier}: {}", restore.output());
        assert_eq!(writes(&server)[0].2["override"], "inherit");
        assert!(
            restore
                .stdout
                .contains("now inherits Guided (2) from the factory default"),
            "{tier}: {}",
            restore.output()
        );
    }
}

#[test]
fn enroll_creates_once_then_reports_already_enrolled_at_both_tiers() {
    for tier in TIERS {
        let (server, _) = api(State {
            version: 0,
            default: 2,
            default_by: None,
            workflow: None,
        });
        let empty = invoke(tier, &server.base_url, &["--agent", AGENT_ID]);
        assert!(
            empty.stdout.contains(&format!(
                "curie {tier} factory-autonomy --agent {AGENT_ID} --enroll"
            )),
            "{tier}: the empty state names the enroll command: {}",
            empty.output()
        );
        let enroll = with_workflow(&["--enroll", "--repository-path", "acme/app", "--json"]);
        let first = invoke(tier, &server.base_url, &enroll);
        assert_eq!(first.code, 0, "{tier}: {}", first.output());
        let sent = writes(&server);
        assert_eq!(sent[0].0, "POST");
        assert_eq!(
            sent[0].1,
            format!("/agents/{AGENT_ID}/factory-autonomy/workflows")
        );
        assert_eq!(
            sent[0].2,
            serde_json::json!({
                "repository": {"kind": "github", "host": "github.com", "project_id": "4242", "path": "acme/app"},
                "workflow_id": 77,
            })
        );
        let value = first.json();
        assert_eq!(value["action"], "enroll");
        assert_eq!(value["changed"], true);
        assert_eq!(value["policy"]["workflows"][0]["override"], 3);

        let again = invoke(tier, &server.base_url, &enroll);
        assert_eq!(again.code, 0, "{tier}: {}", again.output());
        assert_eq!(again.json()["changed"], false);
    }
}

#[test]
fn dry_run_reads_and_never_writes_at_both_tiers() {
    let changes: [Vec<&str>; 4] = [
        vec!["--agent", AGENT_ID, "--default", "trusted"],
        with_workflow(&["--override", "off"]),
        with_workflow(&["--enroll", "--repository-path", "acme/app"]),
        vec!["--agent", AGENT_ID],
    ];
    for tier in TIERS {
        for change in &changes {
            let (server, stored) = api(enrolled(3, serde_json::json!("inherit")));
            let mut argv = change.clone();
            argv.extend_from_slice(&["--dry-run", "--json"]);
            let run = invoke(tier, &server.base_url, &argv);
            assert_eq!(run.code, 0, "{tier} {change:?}: {}", run.output());
            assert!(
                writes(&server).is_empty(),
                "{tier} {change:?}: a dry run sends no mutation"
            );
            let value = run.json();
            assert_eq!(value["dry_run"], true);
            assert_eq!(value["policy"]["version"], 3, "the current readback");
            let state = stored.lock().unwrap();
            assert_eq!((state.version, state.default), (3, 2));
            if change.len() > 2 {
                assert_eq!(
                    value["request"]["path"]
                        .as_str()
                        .map(|p| p.contains(AGENT_ID)),
                    Some(true)
                );
            } else {
                assert!(value["request"].is_null());
            }
        }
        let (server, _) = api(enrolled(3, serde_json::json!("inherit")));
        let human = invoke(
            tier,
            &server.base_url,
            &["--agent", AGENT_ID, "--default", "trusted", "--dry-run"],
        );
        for expected in [
            format!("would send PUT /agents/{AGENT_ID}/factory-autonomy/default  {{"),
            "\"expected_version\":3".to_string(),
            "Current policy:".to_string(),
            "policy version 3".to_string(),
        ] {
            assert!(
                human.stdout.contains(&expected),
                "{tier}: missing {expected:?}: {}",
                human.output()
            );
        }
    }
}

#[test]
fn stale_write_exits_five_with_the_current_value_at_both_tiers() {
    for tier in TIERS {
        let (server, stored) = api(enrolled(7, serde_json::json!(4)));
        let run = invoke(
            tier,
            &server.base_url,
            &with_workflow(&["--override", "inherit", "--expected-version", "6", "--json"]),
        );
        assert_eq!(run.code, CONFLICT_EXIT, "{tier}: {}", run.output());
        let value = run.json();
        assert_eq!(value["conflict"], true);
        assert_eq!(value["code"], "policy_version_conflict");
        assert_eq!(value["exit_code"], CONFLICT_EXIT);
        assert_eq!(value["expected_version"], 6);
        assert_eq!(value["current_version"], 7);
        assert_eq!(value["current_value"], 4);
        assert_eq!(
            value["retry"],
            format!(
                "curie {tier} factory-autonomy --agent {AGENT_ID} --api-url {} {}--repository-kind github \
                 --repository-host github.com --repository-id 4242 --workflow-id 77 \
                 --override inherit --expected-version 7",
                server.base_url,
                default_target(tier)
            )
        );
        assert_eq!(stored.lock().unwrap().workflow, Some(serde_json::json!(4)));

        let (human_server, human) = run_default_stale(tier);
        assert_eq!(human.code, CONFLICT_EXIT, "{tier}: {}", human.output());
        for expected in [
            "Stale write refused: the policy is at version 7, not version 1 as sent",
            "Current value: factory default Guided (2)",
            &format!(
                "curie {tier} factory-autonomy --agent {AGENT_ID} --api-url {} {}--default trusted \
                 --expected-version 7",
                human_server.base_url,
                default_target(tier)
            ),
        ] {
            assert!(
                human.stdout.contains(expected),
                "{tier}: missing {expected:?}: {}",
                human.output()
            );
        }
    }
}

/// The namespace and release a cluster retry always carries, even when they
/// equal the built-in defaults; the local tier has neither.
fn default_target(tier: &str) -> &'static str {
    if tier == "cluster" {
        "--namespace curie --release curie "
    } else {
        ""
    }
}

fn run_default_stale(tier: &str) -> (MockServer, Run) {
    let (server, _) = api(enrolled(7, serde_json::json!(4)));
    let run = invoke(
        tier,
        &server.base_url,
        &[
            "--agent",
            AGENT_ID,
            "--default",
            "3",
            "--expected-version",
            "1",
        ],
    );
    (server, run)
}

#[test]
fn stale_retry_keeps_the_explicit_connection_selection_and_never_the_key() {
    // Cluster: a non-default release and namespace ride along with --api-url.
    let (server, _) = api(enrolled(7, serde_json::json!(4)));
    let run = invoke(
        "cluster",
        &server.base_url,
        &[
            "--agent",
            AGENT_ID,
            "--default",
            "3",
            "--expected-version",
            "1",
            "--namespace",
            "team a",
            "--release",
            "edge",
            "--json",
        ],
    );
    assert_eq!(run.code, CONFLICT_EXIT, "{}", run.output());
    let retry = run.json()["retry"].as_str().unwrap().to_string();
    assert_eq!(
        retry,
        format!(
            "curie cluster factory-autonomy --agent {AGENT_ID} --api-url {} --namespace 'team a' \
             --release edge --default trusted --expected-version 7",
            server.base_url
        )
    );
    assert!(!retry.contains("api-key"), "{retry}");

    // Defaults are carried too: an ambient default is not the target.
    let (server, _) = api(enrolled(7, serde_json::json!(4)));
    let run = invoke(
        "cluster",
        &server.base_url,
        &[
            "--agent",
            AGENT_ID,
            "--default",
            "3",
            "--expected-version",
            "1",
            "--namespace",
            "curie",
            "--release",
            "curie",
            "--json",
        ],
    );
    let retry = run.json()["retry"].as_str().unwrap().to_string();
    assert!(
        retry.contains("--namespace curie --release curie --default trusted"),
        "{retry}"
    );

    // Local: only --api-url, which this test always sets explicitly.
    let (server, _) = api(enrolled(7, serde_json::json!(4)));
    let run = invoke(
        "local",
        &server.base_url,
        &[
            "--agent",
            AGENT_ID,
            "--default",
            "3",
            "--expected-version",
            "1",
            "--json",
        ],
    );
    let retry = run.json()["retry"].as_str().unwrap().to_string();
    assert!(
        retry.contains(&format!("--api-url {}", server.base_url)),
        "{retry}"
    );
    assert!(!retry.contains("api-key"), "{retry}");
}

#[test]
fn stale_retry_as_printed_reaches_the_same_installation_and_succeeds() {
    // Liveness: the printed command, run verbatim plus the key, ends in a write.
    for tier in TIERS {
        let (server, stored) = api(enrolled(7, serde_json::json!(4)));
        let run = invoke(
            tier,
            &server.base_url,
            &[
                "--agent",
                AGENT_ID,
                "--default",
                "3",
                "--expected-version",
                "1",
                "--json",
            ],
        );
        assert_eq!(run.code, CONFLICT_EXIT, "{tier}: {}", run.output());
        let retry = run.json()["retry"].as_str().unwrap().to_string();
        let words: Vec<&str> = retry.split_whitespace().collect();
        assert_eq!(&words[..3], ["curie", tier, "factory-autonomy"]);
        let output = Command::new(bin())
            .args(&words[1..])
            .args(["--api-key", "k"])
            .env_remove("CURIE_API_URL")
            .env_remove("CURIE_API_KEY")
            .env("KUBECONFIG", "/nonexistent/curie-test-kubeconfig")
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(0), "{tier}: {retry}");
        assert_eq!(stored.lock().unwrap().default, 3, "{tier}");
    }
}

#[test]
fn refusals_name_the_reason_and_exit_one() {
    let (server, _) = api(State {
        version: 1,
        default: 2,
        default_by: None,
        workflow: None,
    });
    let not_enrolled = invoke(
        "local",
        &server.base_url,
        &with_workflow(&["--override", "3"]),
    );
    assert_eq!(not_enrolled.code, 1, "{}", not_enrolled.output());
    assert!(
        not_enrolled.stderr.contains("not enrolled"),
        "{}",
        not_enrolled.output()
    );

    let mut unbound = vec![
        "--agent",
        AGENT_ID,
        "--enroll",
        "--repository-path",
        "acme/app",
    ];
    unbound.extend_from_slice(&WORKFLOW);
    unbound[6] = "unbound";
    assert_eq!(unbound[5], "--repository-kind");
    let unbound = invoke("cluster", &server.base_url, &unbound);
    assert_eq!(unbound.code, 1, "{}", unbound.output());
    assert!(
        unbound.stderr.contains("forges config"),
        "{}",
        unbound.output()
    );

    let (server, _) = api(enrolled(2, serde_json::json!("inherit")));
    let mut other = with_workflow(&["--enroll", "--repository-path", "acme/other"]);
    let last = other.len() - 4;
    other[last] = "78";
    assert_eq!(other[last - 1], "--workflow-id");
    let second = invoke("local", &server.base_url, &other);
    assert_eq!(second.code, 1, "{}", second.output());
    assert!(
        second.stderr.contains("one pilot workflow"),
        "{}",
        second.output()
    );

    let unknown = invoke(
        "cluster",
        &server.base_url,
        &["--agent", "77777777-7777-7777-7777-777777777777", "--json"],
    );
    assert_eq!(unknown.code, 1, "{}", unknown.output());
    let error: serde_json::Value = serde_json::from_str(&unknown.stdout).expect("error JSON");
    assert!(
        error["error"]
            .as_str()
            .unwrap_or_default()
            .contains("no agent"),
        "{error}"
    );
}

#[test]
fn level_flags_accept_names_and_numbers_and_refuse_five_and_junk() {
    for tier in TIERS {
        for bad in ["5", "junk", "inherit", "-1"] {
            let (server, _) = api(enrolled(1, serde_json::json!("inherit")));
            let run = invoke(
                tier,
                &server.base_url,
                &["--agent", AGENT_ID, "--default", bad],
            );
            assert_eq!(run.code, 2, "{tier} --default {bad}: {}", run.output());
            assert!(
                server.recorded().is_empty(),
                "{tier}: refused before any request"
            );
        }
        for bad in ["5", "inherits"] {
            let (server, _) = api(enrolled(1, serde_json::json!("inherit")));
            let run = invoke(tier, &server.base_url, &with_workflow(&["--override", bad]));
            assert_eq!(run.code, 2, "{tier} --override {bad}: {}", run.output());
            assert!(server.recorded().is_empty());
        }
        for (raw, level) in [("Autonomous", 4), ("supervised", 1), ("2", 2)] {
            let (server, _) = api(enrolled(1, serde_json::json!("inherit")));
            let run = invoke(
                tier,
                &server.base_url,
                &["--agent", AGENT_ID, "--default", raw],
            );
            assert_eq!(run.code, 0, "{tier} --default {raw}: {}", run.output());
            assert_eq!(writes(&server)[0].2["level"], level);
        }
    }
}

#[test]
fn conflicting_or_partial_flags_are_usage_errors() {
    let cases: Vec<Vec<&str>> = vec![
        with_workflow(&["--override", "3", "--default", "2"]),
        with_workflow(&[
            "--override",
            "3",
            "--enroll",
            "--repository-path",
            "acme/app",
        ]),
        vec!["--agent", AGENT_ID, "--default", "2", "--workflow-id", "77"],
        vec!["--agent", AGENT_ID, "--workflow-id", "77"],
        vec!["--agent", AGENT_ID, "--expected-version", "1"],
        vec![
            "--agent",
            AGENT_ID,
            "--override",
            "3",
            "--workflow-id",
            "77",
        ],
        with_workflow(&[
            "--enroll",
            "--repository-path",
            "acme/app",
            "--expected-version",
            "1",
        ]),
        with_workflow(&["--enroll"]),
        with_workflow(&["--override", "3", "--repository-path", "acme/app"]),
        with_workflow(&["--override", "3", "--workflow-id", "0"]),
        vec!["--default", "2"],
    ];
    for tier in TIERS {
        for argv in &cases {
            let (server, _) = api(enrolled(1, serde_json::json!("inherit")));
            let run = invoke(tier, &server.base_url, argv);
            assert_eq!(run.code, 2, "{tier} {argv:?}: {}", run.output());
            assert!(
                server.recorded().is_empty(),
                "{tier} {argv:?}: refused before any request"
            );
        }
    }
}

#[test]
fn workflow_id_is_limited_to_the_range_the_api_accepts() {
    for tier in TIERS {
        for (id, accepted) in [
            ("9007199254740991", true),
            ("9007199254740993", false),
            ("0", false),
        ] {
            let (server, _) = api(State {
                version: 1,
                default: 2,
                default_by: None,
                workflow: None,
            });
            let mut argv = vec!["--agent", AGENT_ID];
            argv.extend_from_slice(&WORKFLOW[..6]);
            argv.extend_from_slice(&["--workflow-id", id]);
            argv.extend_from_slice(&["--enroll", "--repository-path", "acme/app", "--dry-run"]);
            let run = invoke(tier, &server.base_url, &argv);
            if accepted {
                assert_eq!(run.code, 0, "{tier} {id}: {}", run.output());
            } else {
                assert_eq!(run.code, 2, "{tier} {id}: {}", run.output());
                assert!(
                    server.recorded().is_empty(),
                    "{tier} {id}: refused before any request"
                );
            }
        }
    }
}
