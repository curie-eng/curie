//! Integration: `curie cluster account-links` (ADR 0322).
//!
//! Drives the BUILT BINARY against an in-process mock of the platform API, and
//! validates every `--json` payload against `account-links.schema.json`.

use crate::support;

use std::process::{Command, Output};
use support::{serve, MockServer, Response};

const TENANT: &str = "00000000-0000-0000-0000-000000000001";
const PERSON: &str = "00000000-0000-0000-0000-0000000000c1";
const SLACK: &str = "00000000-0000-0000-0000-0000000000d1";
const GITHUB: &str = "00000000-0000-0000-0000-0000000000d2";
const REVOKED: &str = "00000000-0000-0000-0000-0000000000d3";

fn link(id: &str, namespace: &str, account: &str, revoked: bool) -> serde_json::Value {
    serde_json::json!({
        "id": id,
        "tenant_id": TENANT,
        "identity_namespace_id": namespace,
        "provider_native_id": account,
        "display_label": if namespace == "ns-github" { Some("acme-dev") } else { None },
        "principal_id": PERSON,
        "verification_source": "provider_event_verified",
        "revoked_at": if revoked { Some("2026-12-29T00:00:00Z") } else { None },
    })
}

/// One person with a Slack and a GitHub link on two pages, and one ended link.
fn api() -> MockServer {
    serve(|req| {
        let base = format!("/identity/admin/{TENANT}");
        let (method, path) = (req.method.as_str(), req.path.as_str());
        let answer = |items: Vec<serde_json::Value>, next: Option<&str>| {
            Response::json(
                200,
                &serde_json::json!({"items": items, "next_cursor": next}).to_string(),
            )
        };
        if method == "POST" && path == format!("{base}/links/{SLACK}/revoke") {
            return Response::json(
                200,
                &format!(r#"{{"link_id":"{SLACK}","revoked_at":"2026-12-29T00:00:00Z"}}"#),
            );
        }
        if method == "POST" {
            return Response::json(404, r#"{"detail":{"code":"link_not_found"}}"#);
        }
        match path.strip_prefix(&base).unwrap_or(path) {
            "/namespaces?limit=200" => answer(
                vec![
                    serde_json::json!({"id": "ns-slack", "provider": "slack"}),
                    serde_json::json!({"id": "ns-github", "provider": "github"}),
                ],
                None,
            ),
            "/links?limit=200" => answer(
                vec![
                    link(SLACK, "ns-slack", "U0EXAMPLE1", false),
                    link(REVOKED, "ns-slack", "U0EXAMPLE2", true),
                ],
                Some(REVOKED),
            ),
            p if p == format!("/links?limit=200&after={REVOKED}") => {
                answer(vec![link(GITHUB, "ns-github", "81000001", false)], None)
            }
            _ => Response::json(405, r#"{"detail":"unexpected request"}"#),
        }
    })
}

fn run(base_url: &str, extra: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_curie"))
        .args(["cluster", "account-links"])
        .args(extra)
        .args(["--api-url", base_url, "--api-key", "k"])
        .env_remove("CURIE_API_URL")
        .env_remove("CURIE_API_KEY")
        .env("KUBECONFIG", "/nonexistent/curie-test-kubeconfig")
        .output()
        .expect("run curie cluster account-links")
}

fn payload(output: &Output) -> serde_json::Value {
    assert!(output.status.success(), "{output:?}");
    let value = serde_json::from_slice(&output.stdout).expect("one JSON object");
    let schema: serde_json::Value =
        serde_json::from_str(include_str!("../schema/account-links.schema.json"))
            .expect("account-links.schema.json parses");
    let validator = jsonschema::validator_for(&schema).expect("schema compiles");
    let errors: Vec<String> = validator
        .iter_errors(&value)
        .map(|e| e.to_string())
        .collect();
    assert!(errors.is_empty(), "{errors:?}\n{value}");
    value
}

#[test]
fn the_list_reads_every_page_and_leaves_out_ended_links() {
    let server = api();
    let value = payload(&run(&server.base_url, &["--json"]));
    let rows: Vec<[&str; 4]> = value["links"]
        .as_array()
        .expect("links")
        .iter()
        .map(|row| {
            ["person_id", "provider", "account_id", "link_id"].map(|f| row[f].as_str().unwrap())
        })
        .collect();
    assert_eq!(
        rows,
        vec![
            [PERSON, "github", "81000001", GITHUB],
            [PERSON, "slack", "U0EXAMPLE1", SLACK],
        ]
    );
    assert!(server.recorded().iter().all(|req| req.method == "GET"));

    let text = run(&server.base_url, &[]);
    let text = String::from_utf8_lossy(&text.stdout).into_owned();
    assert!(text.contains("acme-dev") && text.contains(SLACK), "{text}");
    assert!(!text.contains(REVOKED), "{text}");
}

#[test]
fn unlink_removes_exactly_the_named_link() {
    let server = api();
    let value = payload(&run(&server.base_url, &["--unlink", SLACK, "--json"]));
    assert_eq!(value["removed"]["link_id"], SLACK);
    let requests = server.recorded();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, "POST");

    let unknown = run(&server.base_url, &["--unlink", GITHUB, "--json"]);
    assert!(!unknown.status.success(), "{unknown:?}");
}

#[test]
fn a_dry_run_makes_no_request() {
    let server = api();
    for extra in [
        &["--dry-run", "--json"][..],
        &["--unlink", SLACK, "--dry-run", "--json"][..],
    ] {
        assert_eq!(payload(&run(&server.base_url, extra))["dry_run"], true);
    }
    assert!(server.recorded().is_empty());
}
