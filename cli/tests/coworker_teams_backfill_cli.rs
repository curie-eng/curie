//! CLI integration tests for `curie <local|cluster> coworker-teams backfill` (ADR 0307).

use crate::support;

use std::process::{Command, Output};
use std::sync::{Arc, Mutex};

use serde_json::{json, Value};
use support::{serve, Request, Response};

const TEST_API_KEY: &str = "test-platform-key";

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_curie")
}

fn text(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned() + &String::from_utf8_lossy(&output.stderr)
}

fn schema() -> Value {
    serde_json::from_str(include_str!(
        "../schema/coworker-teams-backfill.schema.json"
    ))
    .expect("coworker-teams-backfill schema parses")
}

#[test]
fn local_backfill_loops_until_remaining_is_zero_and_sums_batches() {
    let seen = Arc::new(Mutex::new(
        Vec::<(String, String, Option<String>, Value)>::new(),
    ));
    let seen_cb = Arc::clone(&seen);
    let responses = Arc::new(Mutex::new(
        vec![
            json!({
                "teams_created": 2,
                "work_types_created": 4,
                "legacy_policies_reconciled": 1,
                "work_items_updated": 250,
                "work_items_untyped": 0,
                "skipped_no_team": 3,
                "skipped_deleted_work_type": 2,
                "remaining": 300,
            }),
            json!({
                "teams_created": 0,
                "work_types_created": 0,
                "legacy_policies_reconciled": 0,
                "work_items_updated": 240,
                "work_items_untyped": 10,
                "skipped_no_team": 3,
                "skipped_deleted_work_type": 2,
                "remaining": 50,
            }),
            json!({
                "teams_created": 0,
                "work_types_created": 0,
                "legacy_policies_reconciled": 0,
                "work_items_updated": 45,
                "work_items_untyped": 5,
                "skipped_no_team": 3,
                "skipped_deleted_work_type": 2,
                "remaining": 0,
            }),
        ]
        .into_iter(),
    ));
    let responses_cb = Arc::clone(&responses);

    let server = serve(move |req: &Request| {
        let body: Value = serde_json::from_slice(&req.body).unwrap_or(Value::Null);
        let key = req.header("x-api-key").map(str::to_string);
        seen_cb
            .lock()
            .unwrap()
            .push((req.method.clone(), req.path.clone(), key, body));
        let next = responses_cb
            .lock()
            .unwrap()
            .next()
            .expect("unexpected extra batch request");
        Response::json(200, &next.to_string())
    });

    let output = Command::new(bin())
        .env("KUBECONFIG", "/dev/null")
        .args([
            "--json",
            "local",
            "coworker-teams",
            "backfill",
            "--batch-size",
            "250",
            "--api-url",
            &server.base_url,
            "--api-key",
            TEST_API_KEY,
        ])
        .output()
        .expect("run local coworker-teams backfill");

    assert!(output.status.success(), "{}", text(&output));
    let parsed: Value = serde_json::from_slice(&output.stdout).expect("valid JSON output");
    let validator = jsonschema::validator_for(&schema()).expect("schema compiles");
    assert!(
        validator.is_valid(&parsed),
        "output must match schema: {parsed}"
    );
    assert_eq!(
        parsed,
        json!({
            "batches": 3,
            "teams_created": 2,
            "work_types_created": 4,
            "legacy_policies_reconciled": 1,
            "work_items_updated": 535,
            "work_items_untyped": 15,
            "skipped_no_team": 3,
            "skipped_deleted_work_type": 2,
            "remaining": 0,
        })
    );

    let recorded = seen.lock().unwrap();
    assert_eq!(recorded.len(), 3);
    for (method, path, key, body) in recorded.iter() {
        assert_eq!(method, "POST");
        assert_eq!(path, "/coworker-teams/backfill");
        assert_eq!(key.as_deref(), Some(TEST_API_KEY));
        assert_eq!(body, &json!({"batch_size": 250}));
    }
}

#[test]
fn cluster_backfill_uses_default_batch_size_of_500() {
    let seen = Arc::new(Mutex::new(Vec::<Value>::new()));
    let seen_cb = Arc::clone(&seen);
    let server = serve(move |req: &Request| {
        assert_eq!(req.method, "POST");
        assert_eq!(req.path, "/coworker-teams/backfill");
        let body: Value = serde_json::from_slice(&req.body).expect("valid JSON body");
        seen_cb.lock().unwrap().push(body);
        Response::json(
            200,
            &json!({
                "teams_created": 0,
                "work_types_created": 0,
                "legacy_policies_reconciled": 0,
                "work_items_updated": 12,
                "work_items_untyped": 1,
                "skipped_no_team": 0,
                "skipped_deleted_work_type": 0,
                "remaining": 0,
            })
            .to_string(),
        )
    });

    let output = Command::new(bin())
        .env("KUBECONFIG", "/dev/null")
        .args([
            "--json",
            "cluster",
            "coworker-teams",
            "backfill",
            "--api-url",
            &server.base_url,
            "--api-key",
            TEST_API_KEY,
        ])
        .output()
        .expect("run cluster coworker-teams backfill");

    assert!(output.status.success(), "{}", text(&output));
    let parsed: Value = serde_json::from_slice(&output.stdout).expect("valid JSON output");
    assert_eq!(parsed["batches"], 1);
    assert_eq!(parsed["work_items_updated"], 12);
    assert_eq!(parsed["work_items_untyped"], 1);
    assert_eq!(parsed["remaining"], 0);
    assert_eq!(*seen.lock().unwrap(), vec![json!({"batch_size": 500})]);
}

#[test]
fn dry_run_emits_schema_valid_plan_without_calling_api() {
    let hits = Arc::new(Mutex::new(0usize));
    let hits_cb = Arc::clone(&hits);
    let server = serve(move |_req: &Request| {
        *hits_cb.lock().unwrap() += 1;
        Response::json(500, r#"{"detail":"unexpected"}"#)
    });

    let validator = jsonschema::validator_for(&schema()).expect("schema compiles");
    for tier in ["local", "cluster"] {
        let output = Command::new(bin())
            .env("KUBECONFIG", "/dev/null")
            .args([
                "--json",
                tier,
                "coworker-teams",
                "backfill",
                "--batch-size",
                "100",
                "--api-url",
                &server.base_url,
                "--api-key",
                TEST_API_KEY,
                "--dry-run",
            ])
            .output()
            .expect("run dry-run backfill");
        assert!(output.status.success(), "{tier}: {}", text(&output));
        let parsed: Value = serde_json::from_slice(&output.stdout).expect("valid JSON output");
        assert!(validator.is_valid(&parsed), "{tier}: {parsed}");
        assert_eq!(parsed["dry_run"], true);
        let plan = parsed["plan"].as_array().expect("plan array");
        assert_eq!(plan.len(), 1);
        assert!(plan[0]
            .as_str()
            .unwrap()
            .contains("/coworker-teams/backfill"));
        assert!(plan[0].as_str().unwrap().contains("batch_size=100"));
    }
    assert_eq!(*hits.lock().unwrap(), 0);
}

#[test]
fn invalid_batch_size_is_refused_before_any_request() {
    for bad in ["0", "2001"] {
        let output = Command::new(bin())
            .env("KUBECONFIG", "/dev/null")
            .args([
                "local",
                "coworker-teams",
                "backfill",
                "--batch-size",
                bad,
                "--api-url",
                "http://127.0.0.1:1",
                "--api-key",
                TEST_API_KEY,
            ])
            .output()
            .expect("run backfill with invalid batch size");
        assert_eq!(
            output.status.code(),
            Some(2),
            "batch-size {bad}: {}",
            text(&output)
        );
    }
}

#[test]
fn stalled_batches_fail_instead_of_looping_forever() {
    let calls = Arc::new(Mutex::new(0usize));
    let calls_cb = Arc::clone(&calls);
    let server = serve(move |_req: &Request| {
        *calls_cb.lock().unwrap() += 1;
        Response::json(
            200,
            &json!({
                "teams_created": 0,
                "work_types_created": 0,
                "legacy_policies_reconciled": 0,
                "work_items_updated": 0,
                "work_items_untyped": 0,
                "skipped_no_team": 0,
                "skipped_deleted_work_type": 0,
                "remaining": 10,
            })
            .to_string(),
        )
    });

    let output = Command::new(bin())
        .env("KUBECONFIG", "/dev/null")
        .args([
            "--json",
            "local",
            "coworker-teams",
            "backfill",
            "--api-url",
            &server.base_url,
            "--api-key",
            TEST_API_KEY,
        ])
        .output()
        .expect("run stalled backfill");

    assert_eq!(output.status.code(), Some(1), "{}", text(&output));
    assert_eq!(*calls.lock().unwrap(), 2);
}

#[test]
fn unauthorized_response_stops_without_looping() {
    let calls = Arc::new(Mutex::new(0usize));
    let calls_cb = Arc::clone(&calls);
    let server = serve(move |_req: &Request| {
        *calls_cb.lock().unwrap() += 1;
        Response::json(401, r#"{"detail":"missing or invalid platform API key"}"#)
    });

    let output = Command::new(bin())
        .env("KUBECONFIG", "/dev/null")
        .args([
            "--json",
            "local",
            "coworker-teams",
            "backfill",
            "--api-url",
            &server.base_url,
            "--api-key",
            TEST_API_KEY,
        ])
        .output()
        .expect("run unauthorized backfill");

    assert!(!output.status.success(), "{}", text(&output));
    assert_eq!(*calls.lock().unwrap(), 1);
}

#[test]
fn command_manifest_exposes_coworker_teams_backfill_on_local_and_cluster() {
    let manifest: Value = serde_json::from_str(include_str!("../command-manifest.json"))
        .expect("cli/command-manifest.json parses");
    for tier in ["local", "cluster"] {
        let tier_cmd = manifest["subcommands"]
            .as_array()
            .expect("top-level subcommands")
            .iter()
            .find(|cmd| cmd["name"] == tier)
            .unwrap_or_else(|| panic!("missing tier {tier}"));
        let group = tier_cmd["subcommands"]
            .as_array()
            .expect("tier subcommands")
            .iter()
            .find(|cmd| cmd["name"] == "coworker-teams")
            .unwrap_or_else(|| panic!("missing {tier} coworker-teams"));
        let backfill = group["subcommands"]
            .as_array()
            .expect("coworker-teams subcommands")
            .iter()
            .find(|cmd| cmd["name"] == "backfill")
            .unwrap_or_else(|| panic!("missing {tier} coworker-teams backfill"));
        let args = backfill["args"].as_array().expect("backfill args");
        assert!(args.iter().any(|arg| arg["long"] == "batch-size"));
        assert!(args.iter().any(|arg| arg["long"] == "dry-run"));
    }
}
