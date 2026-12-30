//! Drive the real up/status consumer with recording Helm/Kubernetes processes.
//! Kubernetes Deployment conditions and ContainerStatus shapes follow
//! https://kubernetes.io/docs/concepts/workloads/controllers/deployment/#failed-deployment
//! and https://kubernetes.io/docs/reference/kubernetes-api/workload-resources/pod-v1/.

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::process::{Command, Output};

use serde_json::Value;

struct Fixture(tempfile::TempDir);

impl Fixture {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        for name in ["helm", "kubectl"] {
            let path = temp.path().join(name);
            fs::write(&path, include_str!("data/convergence-driver.py")).unwrap();
            fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
        }
        fs::write(
            temp.path().join("mixed-rollout.json"),
            include_str!("data/mixed-rollout.json"),
        )
        .unwrap();
        Self(temp)
    }

    fn run(&self, verb: &str, scenario: &str) -> Output {
        self.run_mode(verb, scenario, true, false)
    }

    fn run_mode(&self, verb: &str, scenario: &str, json: bool, dry_run: bool) -> Output {
        let mut command = Command::new(env!("CARGO_BIN_EXE_curie"));
        if json {
            command.arg("--json");
        }
        command.args([
            "cluster",
            verb,
            "--namespace",
            "convergence-test",
            "--release",
            "acme-bot",
        ]);
        if dry_run {
            command.arg("--dry-run");
        }
        if verb == "up" {
            command.args([
                "--chart",
                "charts/curie",
                "--dev",
                "--fake-model",
                "--set",
                "agentSandbox.controller.deploy=false",
                "--set",
                "priorityClasses.platform.create=false",
                "--set",
                "priorityClasses.sandbox.create=false",
            ]);
        }
        command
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
            .env("CONVERGENCE_DRIVER_ROOT", self.0.path())
            .env("CONVERGENCE_DRIVER_SCENARIO", scenario)
            .output()
            .unwrap()
    }

    fn json(output: &Output) -> Value {
        serde_json::from_slice(&output.stdout).unwrap_or_else(|error| {
            panic!(
                "invalid JSON ({error}): {} / {}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            )
        })
    }
}

#[test]
fn up_and_status_reject_available_old_ready_plus_failed_replacement() {
    for verb in ["up", "status"] {
        let fixture = Fixture::new();
        let output = fixture.run(verb, "mixed");
        assert_eq!(
            output.status.code(),
            Some(1),
            "{verb}: {} / {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let json = Fixture::json(&output);
        assert!(
            json.to_string().contains("ProgressDeadlineExceeded"),
            "{json}"
        );
        if verb == "status" {
            assert_eq!(json["healthy"], false);
        }
    }
}

#[test]
fn available_only_negative_control_passes_the_broken_rollout_fixture() {
    let fixture: Value = serde_json::from_str(include_str!("data/mixed-rollout.json")).unwrap();
    let conditions = fixture["status"]["conditions"].as_array().unwrap();
    assert!(conditions
        .iter()
        .any(|c| c["type"] == "Available" && c["status"] == "True"));
    assert!(conditions.iter().any(|c| c["type"] == "Progressing"
        && c["status"] == "False"
        && c["reason"] == "ProgressDeadlineExceeded"));
    assert_eq!(fixture["status"]["readyReplicas"], 1);
    assert_eq!(fixture["status"]["unavailableReplicas"], 1);
}

#[test]
fn exact_target_custom_image_and_statefulset_succeed_on_both_paths() {
    for verb in ["up", "status"] {
        let output = Fixture::new().run(verb, "healthy");
        assert!(
            output.status.success(),
            "{verb}: {} / {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let json = Fixture::json(&output);
        if verb == "status" {
            assert_eq!(json["healthy"], true);
        }
    }
}

#[test]
fn status_checks_generation_replicas_images_surplus_and_hook_outcomes() {
    for scenario in [
        "stale-generation",
        "updated-short",
        "ready-short",
        "unavailable",
        "surplus",
        "wrong-image",
        "missing-image-status",
        "hook-failed",
        "init-failed",
        "container-failed",
        "statefulset-old",
        "missing-workload",
        "target-drift",
        "release-failed",
    ] {
        let output = Fixture::new().run("status", scenario);
        assert_eq!(
            output.status.code(),
            Some(1),
            "{scenario}: {}",
            String::from_utf8_lossy(&output.stdout)
        );
        let json = Fixture::json(&output);
        assert_eq!(json["healthy"], false, "{scenario}: {json}");
        assert!(
            !json["pods"]["unhealthy"].as_array().unwrap().is_empty(),
            "{scenario}: {json}"
        );
        assert!(!String::from_utf8_lossy(&output.stdout).contains("PRIVATE_MESSAGE_SENTINEL"));
        assert!(!String::from_utf8_lossy(&output.stderr).contains("PRIVATE_MESSAGE_SENTINEL"));
    }
}

#[test]
fn status_surfaces_safe_terminal_codes_without_messages_or_secret_values() {
    for (scenario, reason) in [
        ("init-failed", "CrashLoopBackOff"),
        ("container-failed", "OOMKilled"),
        ("hook-failed", "BackoffLimitExceeded"),
    ] {
        let output = Fixture::new().run("status", scenario);
        let json = Fixture::json(&output);
        assert!(json.to_string().contains(reason), "{scenario}: {json}");
        assert!(!json.to_string().contains("PRIVATE_MESSAGE_SENTINEL"));
    }
}

#[test]
fn post_helm_up_waits_for_observed_target_instead_of_accepting_first_snapshot() {
    let fixture = Fixture::new();
    let output = fixture.run("up", "converges-later");
    assert!(
        output.status.success(),
        "{} / {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let count: u64 = fs::read_to_string(fixture.0.path().join("observations"))
        .unwrap()
        .parse()
        .unwrap();
    assert!(
        count >= 2,
        "up must observe convergence after the first stale snapshot"
    );
}

#[test]
fn unrelated_same_named_hook_in_another_namespace_does_not_fail_status() {
    let output = Fixture::new().run("status", "foreign-hook");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert_eq!(Fixture::json(&output)["healthy"], true);
}

/// Issue #2858: a leftover failed hook Job from an earlier release of the
/// same name must not fail a healthy current revision. Helm last_run is empty
/// because a fresh install never runs the pre-upgrade hook.
#[test]
fn stale_same_named_hook_job_from_before_this_revision_does_not_fail_convergence() {
    for verb in ["up", "status"] {
        let output = Fixture::new().run(verb, "stale-hook-job");
        assert!(
            output.status.success(),
            "{verb}: {} / {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        if verb == "status" {
            assert_eq!(Fixture::json(&output)["healthy"], true);
        }
        let shown = format!(
            "{} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            !shown.contains("BackoffLimitExceeded"),
            "{verb} treated a pre-revision Job as the current hook: {shown}"
        );
    }
}

/// Negative for #2858: Helm last_run Failed still fails even when the live
/// Job predates this revision and would otherwise be ignored.
#[test]
fn helm_recorded_hook_failure_still_fails_when_the_job_is_stale() {
    let output = Fixture::new().run("status", "stale-job-last-run-failed");
    assert_eq!(
        output.status.code(),
        Some(1),
        "{} / {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let json = Fixture::json(&output);
    assert!(json.to_string().contains("Helm hook failed"), "{json}");
    assert_eq!(json["healthy"], false);
}

/// Negative for #2858: a Failed Job created after last_deployed still fails
/// convergence even when Helm last_run is empty.
#[test]
fn current_revision_failed_hook_job_still_fails_convergence() {
    for verb in ["up", "status"] {
        let output = Fixture::new().run(verb, "current-hook-job");
        assert_eq!(
            output.status.code(),
            Some(1),
            "{verb}: {} / {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let json = Fixture::json(&output);
        assert!(
            json.to_string().contains("BackoffLimitExceeded"),
            "{verb}: {json}"
        );
        if verb == "status" {
            assert_eq!(json["healthy"], false);
        }
    }
}

#[test]
fn failed_helm_up_reports_the_actual_hook_reason_and_redacts_pod_reason_text() {
    let output = Fixture::new().run("up", "helm-hook-fails");
    assert_eq!(output.status.code(), Some(1));
    assert!(Fixture::json(&output)
        .to_string()
        .contains("BackoffLimitExceeded"));
    let output = Fixture::new().run("status", "private-pod-reason");
    assert_eq!(output.status.code(), Some(1));
    assert!(!Fixture::json(&output)
        .to_string()
        .contains("PRIVATE_MESSAGE_SENTINEL"));
}

#[test]
fn legitimate_live_scaling_keeps_target_identity_and_rejects_surplus() {
    let output = Fixture::new().run("status", "scaled");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert_eq!(Fixture::json(&output)["healthy"], true);
    for scenario in ["scaled-surplus", "empty-target"] {
        let output = Fixture::new().run("status", scenario);
        assert_eq!(
            output.status.code(),
            Some(1),
            "{scenario}: {}",
            String::from_utf8_lossy(&output.stdout)
        );
        assert_eq!(Fixture::json(&output)["healthy"], false);
    }
}

// #4496: a kubelet-initiated termination (node-pressure eviction, graceful node
// shutdown) leaves a Succeeded or Failed pod its ReplicaSet never deletes, while
// the Deployment status counts active pods only.
// https://kubernetes.io/docs/concepts/workloads/pods/disruptions/#pod-disruption-conditions
// https://kubernetes.io/docs/concepts/scheduling-eviction/node-pressure-eviction/
#[test]
fn terminal_pods_left_by_evictions_do_not_count_as_replicas() {
    for verb in ["up", "status"] {
        for scenario in [
            "evicted-succeeded",
            "evicted-failed",
            "evicted-old-image-gone-node",
        ] {
            let output = Fixture::new().run(verb, scenario);
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                output.status.success(),
                "{verb} {scenario}: {stdout} / {stderr}"
            );
            let json = Fixture::json(&output);
            if verb == "status" {
                assert_eq!(json["healthy"], true, "{verb} {scenario}: {json}");
            }
            assert!(!stdout.contains("PRIVATE_MESSAGE_SENTINEL"), "{stdout}");
            assert!(!stderr.contains("PRIVATE_MESSAGE_SENTINEL"), "{stderr}");
        }
    }
}

#[test]
fn terminating_terminal_pod_and_active_surplus_still_fail_converge() {
    for verb in ["up", "status"] {
        for scenario in ["evicted-terminating", "surplus"] {
            let output = Fixture::new().run(verb, scenario);
            assert_eq!(
                output.status.code(),
                Some(1),
                "{verb} {scenario}: {} / {}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            let json = Fixture::json(&output);
            if verb == "status" {
                assert_eq!(json["healthy"], false, "{verb} {scenario}: {json}");
            }
            assert!(
                json.to_string()
                    .contains("selected pods=2 desired=1; surplus or missing target replicas"),
                "{verb} {scenario}: {json}"
            );
        }
    }
}

#[test]
fn healthy_admission_sidecar_preserves_named_target_image_verification() {
    let output = Fixture::new().run("status", "healthy-sidecar");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    let output = Fixture::new().run("status", "unready-sidecar");
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(Fixture::json(&output)["healthy"], false);
}

#[test]
fn bounded_post_helm_read_stops_its_hung_process() {
    let fixture = Fixture::new();
    let started = std::time::Instant::now();
    let output = fixture.run("up", "hung-read");
    assert_eq!(output.status.code(), Some(1));
    assert!(Fixture::json(&output).to_string().contains("timed out"));
    assert!(started.elapsed() < std::time::Duration::from_secs(15));
    let pid = fs::read_to_string(fixture.0.path().join("hung-pid")).unwrap();
    // run_capture's kill_on_drop must clean the timed-out external process.
    for _ in 0..20 {
        if !std::path::Path::new("/proc").join(pid.trim()).exists() {
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
    panic!("timed-out convergence process survived");
}

#[test]
fn failed_status_keeps_the_human_report_and_recovery_hint() {
    let output = Fixture::new().run_mode("status", "mixed", false, false);
    assert_eq!(output.status.code(), Some(1));
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stdout.contains("namespace convergence-test"),
        "{stdout} / {stderr}"
    );
    assert!(stdout.contains("revision 2"), "{stdout}");
    assert!(stdout.contains("acme-bot-api-new"), "{stdout}");
    assert!(stderr.contains("ProgressDeadlineExceeded"), "{stderr}");
    assert!(
        stderr.contains("Fix:") && stderr.contains("curie cluster up"),
        "{stderr}"
    );
    assert!(!stdout.contains("PRIVATE_MESSAGE_SENTINEL"));
    assert!(!stderr.contains("PRIVATE_MESSAGE_SENTINEL"));
    let healthy = Fixture::new().run_mode("status", "healthy", false, false);
    assert!(healthy.status.success());
    assert!(String::from_utf8_lossy(&healthy.stdout).contains("revision 2"));
    let json = Fixture::new().run("status", "mixed");
    assert_eq!(
        json.stdout
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
            .count(),
        1
    );
    assert_eq!(Fixture::json(&json)["healthy"], false);
}

#[test]
fn offline_dry_runs_expose_the_real_convergence_readset_and_dynamic_inputs() {
    for verb in ["up", "status"] {
        let fixture = Fixture::new();
        let output = fixture.run_mode(verb, "mixed", true, true);
        assert!(
            output.status.success(),
            "{} / {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let json = Fixture::json(&output);
        let plan = json.to_string();
        assert!(
            plan.contains("helm status acme-bot -n convergence-test -o json"),
            "{verb}: {json}"
        );
        assert!(
            plan.contains("helm get manifest acme-bot -n convergence-test --revision"),
            "{verb}: {json}"
        );
        assert!(
            plan.contains("deployments,statefulsets,daemonsets,pods,jobs"),
            "{verb}: {json}"
        );
        assert!(plan.contains("resolved at runtime"), "{verb}: {json}");
        assert!(
            plan.contains("kubectl get node '<pod-node>' -o json"),
            "{verb}: {json}"
        );
        assert!(plan.contains("requiring get-node access"), "{verb}: {json}");
        if verb == "up" {
            assert!(plan.contains("300 seconds"), "{json}");
        }
        assert!(
            !fixture.0.path().join("calls.jsonl").exists(),
            "dry-run executed a cluster process"
        );
    }
}

#[test]
fn pinned_images_use_reported_manifest_identity_for_regular_and_init_containers() {
    for scenario in ["pinned-healthy", "pinned-pullable"] {
        for verb in ["status", "up"] {
            let output = Fixture::new().run(verb, scenario);
            assert!(
                output.status.success(),
                "{verb}/{scenario}: {} / {}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            if verb == "status" {
                assert_eq!(Fixture::json(&output)["healthy"], true);
            }
        }
    }
}

#[test]
fn pinned_images_reject_mismatched_or_unproven_identity_and_unhealthy_init() {
    for scenario in [
        "pinned-wrong-digest",
        "pinned-wrong-repository",
        "pinned-opaque-id",
        "pinned-pod-drift",
        "pinned-init-failed",
    ] {
        let output = Fixture::new().run("status", scenario);
        assert_eq!(
            output.status.code(),
            Some(1),
            "{scenario}: {}",
            String::from_utf8_lossy(&output.stdout)
        );
        assert_eq!(Fixture::json(&output)["healthy"], false, "{scenario}");
    }
}

#[test]
fn timed_out_observation_retains_last_safe_cause_and_recovery() {
    let fixture = Fixture::new();
    let started = std::time::Instant::now();
    let output = fixture.run("up", "degraded-then-hung");
    assert_eq!(output.status.code(), Some(1));
    let json = Fixture::json(&output);
    assert!(
        json["error"].as_str().unwrap().contains("ImagePullBackOff"),
        "{json}"
    );
    assert!(
        json["error"].as_str().unwrap().contains("timed out"),
        "{json}"
    );
    assert!(
        json["fix"]
            .as_str()
            .unwrap()
            .contains("curie cluster status"),
        "{json}"
    );
    assert!(!json.to_string().contains("PRIVATE_MESSAGE_SENTINEL"));
    assert!(!String::from_utf8_lossy(&output.stderr).contains("PRIVATE_MESSAGE_SENTINEL"));
    assert!(started.elapsed() < std::time::Duration::from_secs(20));
    let pid = fs::read_to_string(fixture.0.path().join("hung-pid")).unwrap();
    for _ in 0..20 {
        if !std::path::Path::new("/proc").join(pid.trim()).exists() {
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
    panic!("timed-out observation process survived");
}

#[test]
fn sibling_tag_alias_requires_same_node_image_inventory_identity() {
    // Actual Kubernetes 1.31/containerd run: one Node.status.images entry
    // groups the requested tag, reported sibling tag and exact imageID.
    // https://kubernetes.io/docs/reference/kubernetes-api/cluster-resources/node-v1/#NodeStatus
    for verb in ["status", "up"] {
        let fixture = Fixture::new();
        let output = fixture.run(verb, "alias-healthy");
        assert!(
            output.status.success(),
            "{verb}: {}",
            String::from_utf8_lossy(&output.stdout)
        );
        if verb == "status" {
            assert_eq!(Fixture::json(&output)["healthy"], true);
        }
        let calls = fs::read_to_string(fixture.0.path().join("calls.jsonl")).unwrap();
        assert!(calls.contains("\"kubectl\", \"get\", \"node\", \"acme-node\""));
    }
}

#[test]
fn sibling_alias_binds_when_one_entry_names_the_running_digest_under_two_repositories() {
    // A kind node that loaded the same image on both sides of midnight UTC
    // holds import-<day1>@D and import-<day2>@D on one inventory entry. Both
    // names are the same manifest digest, so the alias is bound, not ambiguous.
    for verb in ["status", "up"] {
        let output = Fixture::new().run(verb, "alias-reimported-same-digest");
        assert!(
            output.status.success(),
            "{verb}: {}",
            String::from_utf8_lossy(&output.stdout)
        );
        if verb == "status" {
            assert_eq!(Fixture::json(&output)["healthy"], true);
        }
    }
}

#[test]
fn sibling_alias_refuses_unbound_inventory_and_unhealthy_or_stale_containers() {
    for scenario in [
        "alias-split-entry",
        "alias-ambiguous",
        "alias-same-entry-two-digests",
        "alias-missing-entry",
        "alias-wrong-node",
        "alias-no-reported-alias",
        "alias-forbidden",
        "alias-wrong-digest",
        "alias-wrong-repository",
        "alias-opaque-id",
        "alias-pod-drift",
        "alias-init-failed",
    ] {
        let output = Fixture::new().run("status", scenario);
        assert_eq!(
            output.status.code(),
            Some(1),
            "{scenario}: {}",
            String::from_utf8_lossy(&output.stdout)
        );
        assert_eq!(Fixture::json(&output)["healthy"], false, "{scenario}");
        assert!(!String::from_utf8_lossy(&output.stdout).contains("PRIVATE_MESSAGE_SENTINEL"));
        assert!(!String::from_utf8_lossy(&output.stderr).contains("PRIVATE_MESSAGE_SENTINEL"));
    }
}

#[test]
fn shorter_tag_alias_with_same_digest_is_accepted_on_up_and_status() {
    // QA10-01 / #2499: kubelet reports busybox:1.36.1 as busybox:1.36 and
    // clickhouse :25.12.11.4 as :25.12. Containerd lists each tag as its own
    // Node.status.images entry that still names the same repo digest.
    // https://kubernetes.io/docs/reference/kubernetes-api/cluster-resources/node-v1/#NodeStatus
    for verb in ["status", "up"] {
        let fixture = Fixture::new();
        let output = fixture.run(verb, "alias-shorter-split");
        assert!(
            output.status.success(),
            "{verb}: {} / {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        if verb == "status" {
            assert_eq!(Fixture::json(&output)["healthy"], true);
        }
        let calls = fs::read_to_string(fixture.0.path().join("calls.jsonl")).unwrap();
        assert!(
            calls.contains("\"kubectl\", \"get\", \"node\", \"acme-node\""),
            "{verb}: {calls}"
        );
    }
}

#[test]
fn shorter_tag_alias_refuses_omitted_node_inventory_without_binding() {
    // Live k3s Node.status.images cap omits BusyBox. Same-repo imageID is not
    // digest evidence; keep refusing a missing or different digest.
    // https://kubernetes.io/docs/reference/kubernetes-api/cluster-resources/node-v1/#NodeStatus
    let output = Fixture::new().run("status", "alias-shorter-omitted");
    assert_eq!(
        output.status.code(),
        Some(1),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    let json = Fixture::json(&output);
    assert_eq!(json["healthy"], false, "{json}");
    let text = json.to_string();
    assert!(
        text.contains("tagged alias")
            || text.contains("has no unique same-node")
            || text.contains("no ready target image"),
        "{json}"
    );
    assert!(!text.contains("PRIVATE_MESSAGE_SENTINEL"));
}

#[test]
fn shorter_tag_alias_accepts_separate_digest_entry_when_exact_tag_is_present() {
    // Cycle 13 exact requested tag already on the node: tag, shorter alias, and
    // digest as three separate Node.status.images names arrays, plus the same
    // ClickHouse shape.
    // https://kubernetes.io/docs/reference/kubernetes-api/cluster-resources/node-v1/#NodeStatus
    for verb in ["status", "up"] {
        let output = Fixture::new().run(verb, "alias-shorter-separate-digest");
        assert!(
            output.status.success(),
            "{verb}: {} / {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        if verb == "status" {
            assert_eq!(Fixture::json(&output)["healthy"], true);
        }
    }
}

#[test]
fn shorter_tag_alias_refuses_missing_or_wrong_digest() {
    for scenario in ["alias-shorter-missing", "alias-shorter-wrong-digest"] {
        let output = Fixture::new().run("status", scenario);
        assert_eq!(
            output.status.code(),
            Some(1),
            "{scenario}: {} / {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let json = Fixture::json(&output);
        assert_eq!(json["healthy"], false, "{scenario}: {json}");
        let text = json.to_string();
        assert!(
            text.contains("tagged alias") || text.contains("has no unique same-node"),
            "{scenario}: {json}"
        );
        assert!(!text.contains("PRIVATE_MESSAGE_SENTINEL"));
    }
}

#[test]
fn shorter_tag_alias_refuses_omitted_inventory_without_digest() {
    for scenario in [
        "alias-shorter-omitted-missing",
        "alias-shorter-omitted-opaque",
    ] {
        let output = Fixture::new().run("status", scenario);
        assert_eq!(
            output.status.code(),
            Some(1),
            "{scenario}: {} / {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let json = Fixture::json(&output);
        assert_eq!(json["healthy"], false, "{scenario}: {json}");
        let text = json.to_string();
        assert!(
            text.contains("tagged alias")
                || text.contains("has no unique same-node")
                || text.contains("no ready target image"),
            "{scenario}: {json}"
        );
        assert!(!text.contains("PRIVATE_MESSAGE_SENTINEL"));
    }
}

#[test]
fn shorter_tag_alias_falls_back_to_image_id_when_inventory_is_truncated() {
    // #3352: a 50-entry Node.status.images is kubelet's nodeStatusMaxImages
    // cap, so an absent name is unknown, not a mismatch. The running imageID
    // digest in the requested repository is then the binding.
    // https://kubernetes.io/docs/reference/config-api/kubelet-config.v1beta1/
    for verb in ["status", "up"] {
        let output = Fixture::new().run(verb, "alias-shorter-truncated");
        assert!(
            output.status.success(),
            "{verb}: {} / {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        if verb == "status" {
            assert_eq!(Fixture::json(&output)["healthy"], true);
        }
    }
    for scenario in [
        "alias-shorter-truncated-wrong-repository",
        "alias-shorter-truncated-opaque",
    ] {
        let output = Fixture::new().run("status", scenario);
        assert_eq!(
            output.status.code(),
            Some(1),
            "{scenario}: {}",
            String::from_utf8_lossy(&output.stdout)
        );
        assert_eq!(Fixture::json(&output)["healthy"], false, "{scenario}");
    }
}

#[test]
fn chart_default_alias_without_busybox_node_inventory_converges() {
    // The recording driver reads the shipped extractImage scalar. This is red
    // when that scalar is only busybox:1.36.1 because the ready init and
    // DaemonSet container report busybox:1.36 and Node inventory omits it.
    for verb in ["status", "up"] {
        let output = Fixture::new().run(verb, "chart-default-alias-healthy");
        assert!(
            output.status.success(),
            "{verb}: {} / {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        if verb == "status" {
            assert_eq!(Fixture::json(&output)["healthy"], true);
        }
    }
}

#[test]
fn chart_default_alias_refuses_missing_or_wrong_runtime_digest() {
    for scenario in [
        "chart-default-alias-missing-image-id",
        "chart-default-alias-wrong-digest",
    ] {
        for verb in ["status", "up"] {
            let output = Fixture::new().run(verb, scenario);
            assert_eq!(
                output.status.code(),
                Some(1),
                "{verb}/{scenario}: {} / {}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            let json = Fixture::json(&output);
            if verb == "status" {
                assert_eq!(json["healthy"], false, "{scenario}: {json}");
            } else {
                assert!(
                    json["error"]
                        .as_str()
                        .is_some_and(|error| error.contains("no ready target image observation")),
                    "{scenario}: {json}"
                );
            }
            assert!(!json.to_string().contains("PRIVATE_MESSAGE_SENTINEL"));
        }
    }
}

#[test]
fn denied_alias_node_read_returns_structured_up_recovery() {
    let output = Fixture::new().run("up", "alias-forbidden");
    assert_eq!(output.status.code(), Some(1));
    let result = Fixture::json(&output); // Rejects trailing or multiple objects.
    assert!(result["error"]
        .as_str()
        .unwrap()
        .contains("get-node read access"));
    let fix = result["fix"]
        .as_str()
        .expect("denied node read needs structured recovery");
    assert!(
        fix.contains("Node") && fix.contains("digest-pinned") && fix.contains("rerun"),
        "{result}"
    );
    assert!(!String::from_utf8_lossy(&output.stdout).contains("PRIVATE_MESSAGE_SENTINEL"));
    assert!(!String::from_utf8_lossy(&output.stderr).contains("PRIVATE_MESSAGE_SENTINEL"));
}

#[test]
fn workload_and_node_reads_agree_for_one_or_many_targets() {
    // One namespace or Node is read alone; several are read concurrently.
    // Every read outcome must surface the same way on both paths.
    let fixture = Fixture::new();
    let output = fixture.run("status", "alias-shorter-two-nodes");
    assert!(
        output.status.success(),
        "{} / {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(Fixture::json(&output)["healthy"], true);
    let calls = fs::read_to_string(fixture.0.path().join("calls.jsonl")).unwrap();
    for node in ["acme-node", "acme-node-b"] {
        assert!(
            calls.contains(&format!("\"kubectl\", \"get\", \"node\", \"{node}\"")),
            "{calls}"
        );
    }
    let workloads = ["alias-healthy", "foreign-hook"];
    let nodes = ["alias-healthy", "alias-shorter-two-nodes"];
    for (scenarios, fault, message) in [
        (
            workloads,
            "workloads-denied",
            "read target workloads and pods",
        ),
        (
            workloads,
            "workloads-malformed",
            "target workloads and pods are malformed",
        ),
        (
            workloads,
            "workloads-no-items",
            "target workload response has no items",
        ),
        (nodes, "node-denied", "get-node read access"),
        (
            nodes,
            "node-malformed",
            "serving Node image inventory is malformed",
        ),
        (
            nodes,
            "node-mismatch",
            "did not identify the serving Pod's Node",
        ),
    ] {
        for scenario in scenarios {
            let fixture = Fixture::new();
            fs::write(fixture.0.path().join("read-fault"), fault).unwrap();
            let output = fixture.run("status", scenario);
            let text = format!(
                "{}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert_eq!(output.status.code(), Some(1), "{scenario}/{fault}: {text}");
            assert!(text.contains(message), "{scenario}/{fault}: {text}");
        }
    }
}

#[test]
fn barriered_capture_decouples_pause_budget_from_command_timeout() {
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;
    use std::time::Duration;

    let fixture = Fixture::new();
    let real_dir = fixture.0.path().join("real");
    fs::create_dir(&real_dir).unwrap();
    for name in ["helm", "kubectl"] {
        let real_path = real_dir.join(name);
        fs::write(&real_path, include_str!("data/convergence-driver.py")).unwrap();
        fs::set_permissions(&real_path, fs::Permissions::from_mode(0o755)).unwrap();
        let wrapper = fixture.0.path().join(name);
        fs::write(
            &wrapper,
            r#"#!/usr/bin/env python3
import os, socket, subprocess, sys
tool = os.path.basename(sys.argv[0])
args = sys.argv[1:]
result = subprocess.run([os.path.join(os.path.dirname(sys.argv[0]), "real", tool), *args],
                        stdout=subprocess.PIPE, stderr=subprocess.PIPE)
if tool == "kubectl" and args[:2] == ["get", "deployments,statefulsets,daemonsets,pods,jobs"]:
    host, port = os.environ["CURIE_CONVERGENCE_BARRIER"].split(":")
    with socket.create_connection((host, int(port)), timeout=30) as sock:
        sock.settimeout(30)
        sock.sendall(b"workloads:after\n")
        if sock.recv(1) != b"+":
            raise RuntimeError("convergence barrier closed")
sys.stdout.buffer.write(result.stdout)
sys.stderr.buffer.write(result.stderr)
sys.exit(result.returncode)
"#,
        )
        .unwrap();
        fs::set_permissions(wrapper, fs::Permissions::from_mode(0o755)).unwrap();
    }

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let barrier_thread = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut line = String::new();
        BufReader::new(&stream).read_line(&mut line).unwrap();
        assert_eq!(line.trim(), "workloads:after");
        // Pause past the 10-second non-barrier capture budget so reverting
        // the product fix deterministically fails capture().
        std::thread::sleep(Duration::from_millis(10500));
        stream.write_all(b"+").unwrap();
        true
    });

    let output = Command::new(env!("CARGO_BIN_EXE_curie"))
        .args([
            "--json",
            "cluster",
            "status",
            "--namespace",
            "convergence-test",
            "--release",
            "acme-bot",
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
        .env("CONVERGENCE_DRIVER_ROOT", fixture.0.path())
        .env("CONVERGENCE_DRIVER_SCENARIO", "healthy")
        .env("CURIE_CONVERGENCE_BARRIER", addr.to_string())
        .output()
        .unwrap();

    assert!(
        barrier_thread.join().unwrap(),
        "barrier thread did not observe workloads:after"
    );
    assert!(
        output.status.success(),
        "{} / {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(Fixture::json(&output)["healthy"], true);
}
