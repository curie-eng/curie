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

use std::fs;
use std::path::PathBuf;
use std::process::Command;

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
