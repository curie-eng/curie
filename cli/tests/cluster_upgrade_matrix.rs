//! Guards for `curie dev cluster-upgrade-matrix` (#2590).
//!
//! The live scenarios need a task-owned kind install, published v0.8.8
//! artifacts, and candidate images. These tests pin the command surface and
//! the soak-refusal / scenario / checksum guards so a contributor cannot point
//! the matrix at the permanent soak or resolve the candidate binary from PATH.

use std::fs;
use std::path::PathBuf;
use std::process::Command;

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_curie")
}

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("..")
}

fn output_text(output: &std::process::Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned() + &String::from_utf8_lossy(&output.stderr)
}

fn script() -> PathBuf {
    repo_root().join("cli/scripts/cluster-upgrade-matrix.sh")
}

#[test]
fn cluster_upgrade_matrix_script_is_present_and_executable() {
    let path = script();
    assert!(path.is_file(), "missing {}", path.display());
    let mode = fs::metadata(&path).expect("stat").permissions();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert!(
            mode.mode() & 0o111 != 0,
            "cluster-upgrade-matrix.sh must be executable"
        );
    }
}

#[test]
fn cluster_upgrade_matrix_self_test_refuses_soak_unknown_scenario_and_path_curie() {
    let output = Command::new("bash")
        .arg(script())
        .arg("--self-test")
        .current_dir(repo_root())
        .output()
        .expect("run cluster-upgrade-matrix --self-test");
    assert!(
        output.status.success(),
        "self-test failed\n{}",
        output_text(&output)
    );
    let text = output_text(&output);
    assert!(
        text.contains("soak namespace curie refused"),
        "self-test must refuse the permanent soak namespace\n{text}"
    );
    assert!(
        text.contains("soak release curie refused"),
        "self-test must refuse the permanent soak release\n{text}"
    );
    assert!(
        text.contains("unknown scenario refused"),
        "self-test must refuse an unknown scenario\n{text}"
    );
    assert!(
        text.contains("published v0.8.8 chart checksum pinned"),
        "self-test must pin the published v0.8.8 chart checksum\n{text}"
    );
    assert!(
        text.contains("sha256 helper rejected a mismatched fixture"),
        "self-test must demonstrate the checksum guard rejecting a mismatch\n{text}"
    );
    assert!(
        text.contains("candidate binary is not PATH fallback"),
        "self-test must refuse resolving BIN from PATH curie\n{text}"
    );
    assert!(
        text.contains("helm --set KEY=VAL tokens are split"),
        "self-test must pin split --set KEY=VAL argv tokens\n{text}"
    );
    assert!(
        text.contains("cluster upgrade verb is the mutator"),
        "self-test must pin cluster upgrade as the mutator\n{text}"
    );
    assert!(
        text.contains("verified named kind context reaches kubectl helm and cluster upgrade"),
        "self-test must execute all three clients with the verified task-owned kind context\n{text}"
    );
    assert!(
        text.contains("restore_n resumes leftover in_progress 0.10.0"),
        "self-test must pin restore_n resuming leftover in_progress 0.10.0\n{text}"
    );
    assert!(
        text.contains("restore_n clears leftover in_progress after restoring 0.10.0"),
        "self-test must pin restore_n clearing the checkpoint after the 0.10.0 restore\n{text}"
    );
    assert!(
        text.contains("n-to-n1 restores 0.10.0 through restore_n"),
        "self-test must pin n-to-n1 using restore_n\n{text}"
    );
    assert!(
        text.contains("restore_n rolls back to 0.10.0 when a revision exists"),
        "self-test must pin restore_n rolling back to 0.10.0\n{text}"
    );
    assert!(
        text.contains("exclusive_kind_tag untags siblings before and after load"),
        "self-test must pin exclusive_kind_tag untag-before-load\n{text}"
    );
    assert!(
        text.contains("guarded rollback reloads exclusive 0.10.0 images"),
        "self-test must pin guarded rollback reloading 0.10.0 images\n{text}"
    );
    assert!(
        text.contains("rollback-to-serving leaves the pending revision for the CLI"),
        "self-test must refuse recovery helpers in rollback-to-serving\n{text}"
    );
    assert!(
        text.contains("published 0.8.8 rollback reloads 0.8.8 images"),
        "self-test must pin rollback-088 reloading 0.8.8 images\n{text}"
    );
    assert!(
        text.contains("restore_n loads exclusive 0.10.0 images before rollback"),
        "self-test must pin restore_n reloading exclusive 0.10.0 before helm rollback\n{text}"
    );
    assert!(
        text.contains("exclusive_kind_tag skips a reload when the node already holds the tag"),
        "self-test must pin the exclusive_kind_tag early return\n{text}"
    );
    assert!(
        text.contains("load_tag_images invalidates the exclusive kind tag"),
        "self-test must pin load_tag_images invalidating EXCLUSIVE_KIND_TAG\n{text}"
    );
    assert!(
        text.contains("schema heads published=0039"),
        "self-test must pin the published 0.8.8 alembic head\n{text}"
    );
}

#[test]
fn cluster_upgrade_matrix_cluster_surface_refuses_soak_namespace() {
    let output = Command::new(bin())
        .args(["dev", "cluster-upgrade-matrix", "--scenario", "fresh-n"])
        .env("CURIE_BIN", bin())
        .env("CURIE_E2E_NAMESPACE", "curie")
        .env("CURIE_E2E_RELEASE", "t2590")
        .current_dir(repo_root())
        .output()
        .expect("run cluster-upgrade-matrix against soak namespace");
    assert!(
        !output.status.success(),
        "cluster-upgrade-matrix must refuse namespace curie\n{}",
        output_text(&output)
    );
    let text = output_text(&output);
    assert!(
        text.contains("curie") && (text.contains("soak") || text.contains("refus")),
        "refusal must name the soak namespace\n{text}"
    );
}

#[test]
fn cluster_upgrade_matrix_unknown_scenario_exits_nonzero() {
    let output = Command::new("bash")
        .arg(script())
        .args(["--scenario", "not-a-scenario"])
        .current_dir(repo_root())
        .output()
        .expect("run cluster-upgrade-matrix unknown scenario");
    assert!(
        !output.status.success(),
        "unknown scenario must fail\n{}",
        output_text(&output)
    );
    let text = output_text(&output);
    assert!(
        text.contains("unknown scenario"),
        "error must name the unknown scenario\n{text}"
    );
}

#[test]
fn candidate_image_setup_derives_every_n1_tag_from_local_n_before_exclusive_load() {
    let source = fs::read_to_string(script()).expect("read cluster upgrade matrix");
    let prepare = source
        .split_once("prepare_candidate_images() {")
        .map(|(_, rest)| rest.split_once("\n}\n").map_or(rest, |(body, _)| body))
        .expect("prepare_candidate_images function");
    let load_n = prepare
        .find("load_candidate_kind_images \"0.10.0\"")
        .expect("candidate setup must ensure every local 0.10.0 image");
    let derive_n1 = prepare
        .find("retag_candidate_versions \"0.10.0\" \"0.10.1\" required")
        .expect("candidate setup must derive 0.10.1 from the ensured local 0.10.0 images");
    let exclusive_n = prepare
        .find("exclusive_kind_tag \"0.10.0\"")
        .expect("candidate setup must make 0.10.0 exclusive in kind");
    assert!(
        load_n < derive_n1 && derive_n1 < exclusive_n,
        "0.10.1 tags must be derived after local 0.10.0 is ensured and before sibling tags are removed"
    );
    assert!(
        !prepare.contains("retag_candidate_versions \"$src\" \"0.10.1\""),
        "0.10.1 must not depend on an optional upgrade candidate source"
    );

    let retag = source
        .split_once("retag_candidate_versions() {")
        .map(|(_, rest)| rest.split_once("\n}\n").map_or(rest, |(body, _)| body))
        .expect("retag_candidate_versions function");
    assert!(
        retag.contains("for img in \"${IMAGES[@]}\"")
            && retag.contains("[[ \"$required\" == required ]]")
            && retag.contains("die \"required source image $img:$src_tag is not local\""),
        "required candidate retagging must cover every app image and fail closed when a source is absent"
    );
}

#[test]
fn published_v089_rollback_scenario_is_strict_and_keeps_guarded_rollback() {
    let source = fs::read_to_string(script()).expect("read cluster upgrade matrix");
    let catalog: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(repo_root().join("cli/src/application_schema_windows.json"))
            .expect("read application schema catalog"),
    )
    .expect("parse application schema catalog");
    for version in ["0.9.0", "0.9.1"] {
        assert_eq!(
            catalog["windows"][version]["schema_min"], "0001",
            "the released {version} rollback floor must remain pinned"
        );
        assert_eq!(
            catalog["windows"][version]["schema_head"], "0044",
            "the released {version} rollback head must remain pinned"
        );
    }
    assert_eq!(
        catalog["windows"]["0.9.2"]["schema_min"], "0045",
        "released 0.9.2 must begin at its schema compatibility floor"
    );
    assert_eq!(
        catalog["windows"]["0.9.2"]["schema_head"], "0045",
        "released 0.9.2 must stop at its schema compatibility head"
    );
    assert_eq!(
        catalog["windows"]["0.10.0"]["schema_head"], "0058",
        "the candidate 0.10.0 rollback head must match this tree"
    );
    assert!(
        source.contains("rollback-published-089"),
        "published 0.8.9 must be an additive matrix scenario"
    );
    assert!(
        source.contains(
            "CHART_089_SHA=\"ee57017fe3009c35a4390b0c0555c44249ba98bba1d4f53f12aa3944b2bd5e5e\""
        ),
        "published 0.8.9 chart digest must stay pinned"
    );
    assert!(
        source.contains(
            "CLI_089_SHA=\"b8f3a00bcbf0920ae61e55039aa6a9d48e4d302db88a8c97e8148905569c0e9a\""
        ),
        "published 0.8.9 Linux CLI digest must stay pinned"
    );

    let install_089 = source
        .split_once("helm_install_089() {")
        .map(|(_, rest)| rest.split_once("\n}\n").map_or(rest, |(body, _)| body))
        .expect("helm_install_089 function");
    let remote_refresh = install_089
        .find("for img in \"${IMAGES[@]}\"")
        .expect("published 0.8.9 install must refresh every required app image");
    let image_ref = install_089[remote_refresh..]
        .find("ref=\"$(image_for \"$img\" \"0.8.9\")\"")
        .map(|offset| remote_refresh + offset)
        .expect("published image refresh must use the canonical ghcr.io image helper");
    let pull = install_089[image_ref..]
        .find("bash \"$REPO_ROOT/.github/scripts/pull-image.sh\" \"$ref\"")
        .map(|offset| image_ref + offset)
        .expect("published image refresh must fail closed when a remote pull fails");
    let load = install_089
        .find("load_tag_images \"0.8.9\"")
        .expect("published images must be loaded into kind");
    let install = install_089
        .find("helm_ns install")
        .expect("published chart must be installed");
    assert!(
        remote_refresh < image_ref && image_ref < pull && pull < load && load < install,
        "every ghcr.io 0.8.9 image must be refreshed before kind load and Helm install"
    );
    assert!(
        !install_089.contains("bash \"$REPO_ROOT/.github/scripts/pull-image.sh\" \"$ref\" ||"),
        "published image refresh must not suppress a pull failure"
    );

    let scenario = source
        .split_once("run_rollback_published_089() {")
        .map(|(_, rest)| rest.split_once("\n}\n").map_or(rest, |(body, _)| body))
        .expect("run_rollback_published_089 function");
    let published_install = scenario
        .split_once("helm_install_089")
        .and_then(|(_, rest)| rest.split_once("cluster_upgrade \"0.10.0\""))
        .map(|(body, _)| body)
        .expect("published 0.8.9 install assertions");
    assert!(
        published_install.contains("assert_alembic \"$PUBLISHED_HEAD\"")
            && !published_install.contains("assert_alembic \"$TARGET_HEAD\""),
        "the real published 0.8.9 artifact must be observed at its released 0039 head"
    );
    assert!(
        scenario.contains("get manifest")
            && scenario.contains("app.kubernetes.io/component=schema-compat")
            && scenario.contains("grep"),
        "scenario must retain the real manifest and assert labeled metadata is absent"
    );
    assert!(
        scenario.contains("status != 0")
            && scenario.contains("0.8.9")
            && scenario.contains("PUBLISHED_HEAD")
            && scenario.contains("TARGET_HEAD")
            && scenario.contains("outside its declared schema range")
            && scenario.contains("if echo \"$err\" | grep -F \"could not establish\"")
            && scenario.contains("failed identity classification"),
        "scenario must require a nonzero range refusal naming 0.8.9, published head 0039, and the live candidate head while rejecting identity failures"
    );
    assert!(
        scenario.contains("helm_version") && scenario.contains("0.10.0"),
        "refusal must leave the deployed 0.10.0 revision unchanged"
    );
    assert!(
        scenario.matches("assert_sentinel").count() >= 2
            && scenario.contains("assert_alembic \"$TARGET_HEAD\"")
            && scenario.contains("readyReplicas")
            && scenario.contains("api_health"),
        "refusal must retain the sentinel, candidate Alembic head, and a ready API"
    );
    assert!(
        scenario.contains("run_guarded_rollback"),
        "the same scenario must prove one guarded rollback refusal"
    );

    let guarded = source
        .split_once("run_guarded_rollback() {")
        .map(|(_, rest)| rest.split_once("\n}\n").map_or(rest, |(body, _)| body))
        .expect("run_guarded_rollback function");
    assert!(
        guarded.contains("assert_sentinel")
            && guarded.contains("assert_alembic \"$TARGET_HEAD\"")
            && guarded.contains("outside its declared schema range"),
        "guarded rollback must refuse the older release and retain the sentinel and live Alembic head"
    );
}

fn run_script(args: &[&str], envs: &[(&str, &str)]) -> std::process::Output {
    let mut cmd = Command::new("bash");
    cmd.arg(script()).args(args).current_dir(repo_root());
    for (k, v) in envs {
        cmd.env(k, v);
    }
    cmd.output().expect("run cluster-upgrade-matrix")
}

fn bash_array_from_script(name: &str) -> Vec<String> {
    let source = fs::read_to_string(script()).expect("read cluster upgrade matrix");
    let body = source
        .split_once(&format!("\n{name}=("))
        .and_then(|(_, rest)| rest.split_once(')'))
        .map(|(body, _)| body)
        .unwrap_or_else(|| panic!("script must define array {name}"));
    body.split_whitespace().map(str::to_owned).collect()
}

const PHASED: [&str; 2] = ["fail-every-phase", "interrupt-resume"];

#[test]
fn list_shards_json_covers_every_scenario_and_phase_exactly_once() {
    let output = run_script(&["--list-shards", "--json"], &[]);
    assert!(
        output.status.success(),
        "--list-shards --json failed\n{}",
        output_text(&output)
    );
    let manifest: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("--list-shards --json must emit JSON");
    let shards = manifest["shards"].as_array().expect("shards array");
    let ids: Vec<&str> = shards
        .iter()
        .map(|s| s["id"].as_str().expect("shard id"))
        .collect();
    assert_eq!(
        ids,
        [
            "s01", "s02", "s03", "s04", "s05", "s06", "s07", "s08", "s09", "s11", "s13", "s14",
            "s15", "s16", "s17", "s18", "s19", "s20", "s21",
        ],
        "canonical shard ids\n{manifest}"
    );
    let rollback_shard = shards
        .iter()
        .find(|shard| shard["id"] == "s17")
        .expect("rollback-to-serving shard s17");
    assert_eq!(
        rollback_shard["scenarios"],
        serde_json::json!([{"name": "rollback-to-serving", "phases": null}]),
        "s17 must run rollback-to-serving"
    );
    let terminal_shard = shards
        .iter()
        .find(|shard| shard["id"] == "s19")
        .expect("terminal-pods shard s19");
    assert_eq!(
        terminal_shard["scenarios"],
        serde_json::json!([{"name": "terminal-pods", "phases": null}]),
        "s19 must run terminal-pods"
    );

    let mut unsplit: Vec<String> = Vec::new();
    let mut phases: std::collections::BTreeMap<String, Vec<String>> = Default::default();
    for shard in shards {
        let id = shard["id"].as_str().unwrap();
        let setup = shard["setup"].as_bool().expect("shard setup flag");
        assert_eq!(
            setup,
            !matches!(id, "s01" | "s11"),
            "setup flag wrong for {id}"
        );
        for item in shard["scenarios"].as_array().expect("scenarios array") {
            let name = item["name"].as_str().expect("scenario name").to_owned();
            if PHASED.contains(&name.as_str()) {
                let list = item["phases"].as_array().unwrap_or_else(|| {
                    panic!("phased scenario {name} in {id} must be split by phase")
                });
                assert!(!list.is_empty(), "{name} in {id} has no phases");
                phases
                    .entry(name)
                    .or_default()
                    .extend(list.iter().map(|p| p.as_str().expect("phase").to_owned()));
            } else {
                assert!(
                    item["phases"].is_null(),
                    "{name} in {id} must have phases null"
                );
                unsplit.push(name);
            }
        }
    }

    let mut matrix_phases = bash_array_from_script("MATRIX_PHASES");
    assert_eq!(
        matrix_phases,
        [
            "plan",
            "validate",
            "drain_preflight",
            "checkpoint",
            "migrate",
            "apply",
            "converge",
            "canary",
            "commit"
        ]
    );
    matrix_phases.sort();
    let mut interrupt_phases = bash_array_from_script("INTERRUPT_PHASES");
    assert_eq!(
        interrupt_phases,
        ["checkpoint", "migrate", "apply", "commit"]
    );
    interrupt_phases.sort();
    for (name, want, label) in [
        ("fail-every-phase", &matrix_phases, "MATRIX_PHASES"),
        ("interrupt-resume", &interrupt_phases, "INTERRUPT_PHASES"),
    ] {
        let mut got = phases.get(name).cloned().unwrap_or_default();
        got.sort();
        assert_eq!(&got, want, "{name} phases must cover {label} once each");
    }

    let mut expected: Vec<String> = bash_array_from_script("SCENARIOS_ALL")
        .into_iter()
        .filter(|s| !PHASED.contains(&s.as_str()))
        .collect();
    expected.sort();
    unsplit.sort();
    assert_eq!(
        unsplit, expected,
        "non-phased scenarios must each appear once"
    );
}

#[test]
fn self_test_checks_shard_coverage_and_timing() {
    let output = run_script(&["--self-test"], &[]);
    let text = output_text(&output);
    assert!(output.status.success(), "self-test failed\n{text}");
    for needle in [
        "shard manifest covers every scenario exactly once",
        "shard coverage refused a dropped scenario",
        "shard coverage refused a duplicated scenario",
        "shard coverage refused a dropped phase",
        "shard coverage refused a duplicated phase",
        "per-scenario timing recorded",
        "apply-kill-takeover uses the binary without harness recovery",
        "apply-kill-takeover sends SIGKILL to every descendant",
        "apply-kill-takeover retains its verified private kind context",
        "adopted named kind cluster retained its private context",
        "invalid kind kubeconfig refused before runtime calls",
        "mismatched kind server refused before runtime calls",
        "terminal-pods runs in setup shard s19",
        "terminal-pods asserts healthy status with terminal pods, a succeeded upgrade, and the surplus refusal",
        "shard coverage refused a dropped terminal-pods",
    ] {
        assert!(
            text.contains(needle),
            "self-test must print `{needle}`\n{text}"
        );
    }
    let source = fs::read_to_string(script()).expect("read script");
    assert!(
        source.contains("phases=") && source.contains("elapsed_seconds="),
        "timing log line must carry phases and elapsed_seconds"
    );
}

const GOOD_SHARDS: &str =
    "s01 nosetup soak-refusal fresh-n n1-to-n-nonempty same-version rollback-published-088 migration-crash
s02 setup fail-every-phase:plan+validate+drain_preflight
s03 setup fail-every-phase:checkpoint+migrate+apply
s04 setup fail-every-phase:converge
s05 setup fail-every-phase:canary
s06 setup fail-every-phase:commit
s07 setup interrupt-resume:checkpoint+migrate
s08 setup interrupt-resume:apply+commit
s09 setup n-to-n1 guarded-rollback
s11 nosetup rollback-published-089
s13 setup converge-negative
s14 setup previous-serves
s15 setup runner-layer-retire
s16 setup apply-kill-takeover
s17 setup rollback-to-serving
s18 setup hook-fail-not-serving
s19 setup terminal-pods
s20 setup rollback-interrupted
s21 setup rollback-uncatalogued";

fn assert_override_refused(manifest: &str, what: &str) {
    assert_ne!(
        manifest, GOOD_SHARDS,
        "fixture for {what} must differ from the good manifest"
    );
    let output = run_script(&["--self-test"], &[("CURIE_E2E_SHARDS_OVERRIDE", manifest)]);
    let text = output_text(&output);
    assert!(
        !output.status.success(),
        "{what} must fail self-test\n{text}"
    );
    assert!(text.contains("shard coverage failed"), "{what}\n{text}");
}

#[test]
fn good_override_passes_self_test() {
    let output = run_script(
        &["--self-test"],
        &[("CURIE_E2E_SHARDS_OVERRIDE", GOOD_SHARDS)],
    );
    let text = output_text(&output);
    assert!(
        output.status.success(),
        "canonical override must pass\n{text}"
    );
    assert!(
        text.contains("shard manifest covers every scenario exactly once"),
        "{text}"
    );
}

#[test]
fn self_test_fails_when_override_drops_a_scenario() {
    assert_override_refused(
        &GOOD_SHARDS.replace(" migration-crash", ""),
        "dropped scenario",
    );
}

#[test]
fn self_test_fails_when_override_drops_rollback_to_serving() {
    assert_override_refused(
        &GOOD_SHARDS.replace("\ns17 setup rollback-to-serving", ""),
        "dropped rollback-to-serving scenario",
    );
}

#[test]
fn self_test_fails_when_override_drops_rollback_uncatalogued() {
    assert_override_refused(
        &GOOD_SHARDS.replace("\ns21 setup rollback-uncatalogued", ""),
        "dropped rollback-uncatalogued scenario",
    );
}

#[test]
fn self_test_fails_when_override_drops_runner_layer_retire() {
    assert_override_refused(
        &GOOD_SHARDS.replace("\ns15 setup runner-layer-retire", ""),
        "dropped runner-layer-retire scenario",
    );
}

#[test]
fn self_test_fails_when_override_drops_terminal_pods() {
    assert_override_refused(
        &GOOD_SHARDS.replace("\ns19 setup terminal-pods", ""),
        "dropped terminal-pods scenario",
    );
}

#[test]
fn self_test_fails_when_override_duplicates_a_scenario() {
    assert_override_refused(
        &GOOD_SHARDS.replace(
            "s11 nosetup rollback-published-089",
            "s11 nosetup rollback-published-089 fresh-n",
        ),
        "duplicated scenario",
    );
}

#[test]
fn self_test_fails_when_override_drops_a_phase() {
    assert_override_refused(
        &GOOD_SHARDS.replace(
            "interrupt-resume:checkpoint+migrate",
            "interrupt-resume:checkpoint",
        ),
        "dropped phase",
    );
}

#[test]
fn self_test_fails_when_override_duplicates_a_phase() {
    assert_override_refused(
        &GOOD_SHARDS.replace(
            "fail-every-phase:converge",
            "fail-every-phase:converge+plan",
        ),
        "duplicated phase",
    );
}

#[test]
fn self_test_fails_when_override_runs_phased_scenario_unsplit() {
    assert_override_refused(
        &GOOD_SHARDS.replace(
            "s08 setup interrupt-resume:apply+commit",
            "s08 setup interrupt-resume:apply+commit\ns14 setup interrupt-resume",
        ),
        "unsplit phased scenario",
    );
}

#[test]
fn self_test_fails_when_interrupt_resume_runs_a_phase_outside_interrupt_phases() {
    assert_override_refused(
        &GOOD_SHARDS.replace(
            "interrupt-resume:apply+commit",
            "interrupt-resume:apply+commit+plan",
        ),
        "interrupt-resume phase outside INTERRUPT_PHASES",
    );
}

#[test]
fn unknown_shard_is_refused() {
    let output = run_script(&["--shard", "nope"], &[]);
    let text = output_text(&output);
    assert!(!output.status.success(), "unknown shard must fail\n{text}");
    assert!(text.contains("unknown shard"), "{text}");
}

#[test]
fn shard_and_scenario_together_are_refused() {
    let output = run_script(&["--shard", "s01", "--scenario", "fresh-n"], &[]);
    let text = output_text(&output);
    assert!(
        !output.status.success(),
        "--shard with --scenario must fail\n{text}"
    );
    assert!(text.contains("--shard and --scenario"), "{text}");
}

#[test]
fn cluster_upgrade_matrix_every_listed_shard_id_resolves() {
    // CI runs `--shard <id>` for each id `--list-shards` prints; a lookup that
    // refuses a listed id fails every shard before any cluster work (#2733).
    let listed = run_script(&["--list-shards"], &[]);
    assert!(listed.status.success());
    let manifest = String::from_utf8_lossy(&listed.stdout).to_string();
    for line in manifest.lines().filter(|l| !l.trim().is_empty()) {
        let id = line.split_whitespace().next().unwrap();
        let output = run_script(&["--shard", id, "--resolve-shard"], &[]);
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            output.status.success(),
            "listed shard {id} must resolve\n{text}"
        );
    }
}

#[test]
fn apply_kill_takeover_waits_for_hook_jobs_before_matching_dry_and_real_takeover() {
    let source = fs::read_to_string(script()).expect("read cluster upgrade matrix");
    let body = source
        .split_once("run_apply_kill_takeover() {")
        .map(|(_, rest)| rest.split_once("\n}\n").map_or(rest, |(body, _)| body))
        .expect("run_apply_kill_takeover function");
    let wait_start = body
        .find("local running_hooks deadline=$((SECONDS + 600))")
        .expect("takeover must bound the hook Job wait at 600 seconds");
    let wait_end = body[wait_start..]
        .find("\n    done\n")
        .map(|offset| wait_start + offset + "\n    done\n".len())
        .expect("hook Job wait must finish before attempting takeover");
    let hook_wait = &body[wait_start..wait_end];
    assert!(
        hook_wait.contains("running_hooks=\"$(running_release_hook_jobs)\"")
            && hook_wait.contains("[[ -n \"$running_hooks\" ]] || break")
            && hook_wait.contains("(( SECONDS < deadline )) || die"),
        "takeover must wait for zero running hook Jobs and refuse on timeout"
    );
    let matching_dry = body
        .find("\"$BIN\" --json cluster upgrade --yes --to \"0.10.1\" --dry-run --take-over \"$holder\"")
        .expect("matching dry takeover must use the real binary");
    let real_takeover = body
        .find("\"$BIN\" --json cluster upgrade --yes --to \"0.10.1\" --take-over \"$holder\"")
        .expect("real takeover must use the real binary");
    assert!(
        wait_end < matching_dry && matching_dry < real_takeover,
        "the hook Job wait must finish before matching dry and real takeover; a running hook correctly refuses both"
    );
}

#[test]
fn apply_kill_takeover_dry_plan_accepts_prose_and_rejects_reversed_recovery_commands() {
    let source = fs::read_to_string(script()).expect("read cluster upgrade matrix");
    let body = source
        .split_once("run_apply_kill_takeover() {")
        .map(|(_, rest)| rest.split_once("\n}\n").map_or(rest, |(body, _)| body))
        .expect("run_apply_kill_takeover function");
    let assertion = body
        .split_once("2>\"$EVIDENCE_DIR/apply-kill-takeover-dry-plan.err\"")
        .and_then(|(_, rest)| rest.split_once("python3 -c '"))
        .and_then(|(_, rest)| {
            rest.split_once("\n' \"$EVIDENCE_DIR/apply-kill-takeover-dry-plan.json\"")
        })
        .map(|(python, _)| python)
        .expect("matching dry takeover Python assertion");
    let helper_at = source
        .find("check_explicit_helm_plan() {")
        .expect("explicit helm plan helper");
    let helper = &source[helper_at
        ..helper_at
            + source[helper_at..]
                .find("\nrun_apply_kill_takeover() {")
                .expect("helper ends before apply-kill-takeover")];
    let fixture = tempfile::tempdir().expect("dry plan fixture");
    let plan_path = fixture.path().join("plan.json");
    let write_plan = |plan: &[&str]| {
        fs::write(
            &plan_path,
            serde_json::to_vec(&serde_json::json!({"dry_run": true, "plan": plan}))
                .expect("serialize dry plan"),
        )
        .expect("write dry plan fixture");
    };
    let run_prose = |plan: &[&str]| {
        write_plan(plan);
        Command::new("python3")
            .args(["-c", assertion])
            .arg(&plan_path)
            .args(["example-holder", "acme-release", "2", "ns"])
            .output()
            .expect("run the matrix dry takeover prose assertion")
    };
    let run_order = |plan: &[&str]| {
        write_plan(plan);
        Command::new("bash")
            .arg("-c")
            .arg(format!(
                "{helper}\ncheck_explicit_helm_plan takeover \"$1\" acme-release 2 ns"
            ))
            .arg("check_explicit_helm_plan")
            .arg(&plan_path)
            .output()
            .expect("run the matrix explicit helm plan helper")
    };
    let context = "example-context";
    let rollback_plan =
        format!("helm --kube-context {context} rollback acme-release 2 -n ns --wait --timeout 15m");
    let mut plan = [
        "phase plan: 0.10.0 -> 0.10.1",
        "phase validate: configuration overlay migration and pre-mutation refusals",
        "take over upgrade ownership from example-holder",
        rollback_plan.as_str(),
        "phase drain_preflight: confirm the worker workload is reachable; the worker upgrade drain gate itself runs later, inside Apply's Helm pre-upgrade hook (issue 2010)",
        "phase checkpoint: persist recoverable release state",
        "phase migrate: checkpoint boundary only; the chart's pre-upgrade hook Job performs schema migration during apply",
        "helm upgrade acme-release /example/charts/curie-0.10.1.tgz -n ns --wait --timeout 21900s -f <retained-values>",
        "phase converge: exact images, generations, replicas, unavailable=0, hooks, queues, manifest",
        "phase canary: target-version smoke",
        "phase commit: record known-good version",
        "config schema: 0.8.8 -> 0.9.0",
    ];
    let prose = run_prose(&plan);
    assert!(
        prose.status.success(),
        "ordinary apostrophes in plan prose must not be parsed as shell commands\n{}",
        output_text(&prose)
    );
    let valid = run_order(&plan);
    assert!(
        valid.status.success(),
        "captured plan with context-prefixed rollback before unprefixed upgrade must pass\n{}",
        output_text(&valid)
    );

    let context_prefix = format!("--kube-context {context} ");
    let context_argument = format!("--kube-context {context}");
    for (original, replacement) in [
        ("rollback acme-release", "rollback acme-other-release"),
        ("acme-release 2", "acme-release 9"),
        ("-n ns", "-n acme-other-namespace"),
        (context_prefix.as_str(), ""),
        (context_argument.as_str(), "--kube-context ''"),
        ("--wait ", ""),
        ("--wait", "--wait=false"),
        (" --timeout 15m", ""),
        ("--timeout 15m", "--timeout 5m"),
    ] {
        let rollback = plan[3].replace(original, replacement);
        let mut invalid_plan = plan;
        invalid_plan[3] = &rollback;
        let invalid = run_order(&invalid_plan);
        assert!(
            !invalid.status.success(),
            "takeover must reject rollback replacement {original:?} -> {replacement:?}\n{}",
            output_text(&invalid)
        );
    }

    let prefixed_upgrade = plan[7].replace(
        "helm upgrade",
        &format!("helm --kube-context {context} upgrade"),
    );
    let mut invalid_plan = plan;
    invalid_plan[7] = &prefixed_upgrade;
    let invalid = run_order(&invalid_plan);
    assert!(
        !invalid.status.success(),
        "takeover must require the unprefixed upgrade emitted by helm_upgrade_argv\n{}",
        output_text(&invalid)
    );

    plan.swap(3, 7);
    let prose_reversed = run_prose(&plan);
    assert!(
        prose_reversed.status.success(),
        "plan prose stays valid when recovery commands are reversed\n{}",
        output_text(&prose_reversed)
    );
    let reversed = run_order(&plan);
    assert!(
        !reversed.status.success(),
        "the explicit helm plan helper must reject upgrade before rollback"
    );
    assert!(
        output_text(&reversed).contains("dry run did not plan rollback before upgrade"),
        "reversed commands must fail the recovery ordering assertion\n{}",
        output_text(&reversed)
    );
}

#[test]
fn migration_crash_lets_the_interrupted_upgrade_exit_on_its_own() {
    // Helm ends a hook wait on the deleted Job's Deleted event, so the first
    // upgrade finishes by itself. A timed kill raced that completion and could
    // land in Helm's commit window, leaving no deployed revision.
    let source = fs::read_to_string(script()).expect("read script");
    let start = source
        .find("run_migration_crash() {")
        .expect("run_migration_crash defined");
    let body = &source[start..start + source[start..].find("\n}\n").unwrap()];
    let pos = |needle: &str| {
        body.find(needle)
            .unwrap_or_else(|| panic!("run_migration_crash must contain `{needle}`\n{body}"))
    };
    let interrupt = pos("migration_crash_interrupt_once \"$pid\"");
    let bound = pos("SECONDS + MIGRATION_CRASH_EXIT_SECONDS");
    let stop = pos("terminate_tree \"$pid\"");
    let hung = pos("still running ${MIGRATION_CRASH_EXIT_SECONDS}s");
    let waited = pos("wait \"$pid\"");
    let first = pos("migration-crash-first");
    let retry = pos("migration-crash-retry");
    assert!(
        interrupt < bound && bound < stop && stop < hung,
        "a hang past the deadline must fail after the interrupt"
    );
    assert!(hung < waited && waited < first && first < retry);
    for forbidden in [
        "recover_killed_upgrade_ownership",
        "recover_helm_lock",
        "kill -9",
    ] {
        assert!(
            !body.contains(forbidden),
            "run_migration_crash must not recover from a kill: `{forbidden}`\n{body}"
        );
    }
    let output = run_script(&["--self-test"], &[]);
    let text = output_text(&output);
    for line in [
        "migration-crash waits for the interrupted upgrade to exit on its own",
        "migration-crash leaves a slow first upgrade to finish on its own",
        "migration-crash fails a hung first upgrade without retrying",
    ] {
        assert!(text.contains(line), "missing `{line}`\n{text}");
    }
}

/// The CRI section of `containerd config dump` from the pinned
/// kindest/node:v1.31.4 image, trimmed to the keys the loader reads.
const KIND_NODE_CONTAINERD_DUMP: &str = r#"version = 2

[plugins]

  [plugins."io.containerd.grpc.v1.cri"]

    [plugins."io.containerd.grpc.v1.cri".containerd]
      default_runtime_name = "runc"
      disable_snapshot_annotations = true
      discard_unpacked_layers = true
      snapshotter = "overlayfs"

  [plugins."io.containerd.transfer.v1.local"]

    [[plugins."io.containerd.transfer.v1.local".unpack_config]]
      platform = "linux/amd64"
      snapshotter = "overlayfs"
"#;

const FAKE_KIND: &str = r#"#!/usr/bin/env bash
printf 'kind %s\n' "$*" >>"$FAKE_LOG"
if [[ "$1 $2" == "get nodes" && "$3" == "--name" && "$4" == "$FAKE_CLUSTER" ]]; then
    [[ -n "$FAKE_NODES" ]] && printf '%s\n' $FAKE_NODES
    [[ -n "$FAKE_NODES" ]] || echo "No kind nodes found for cluster \"$4\"." >&2
    exit 0
fi
exit 97
"#;

const FAKE_DOCKER: &str = r#"#!/usr/bin/env bash
case "$1" in
version)
    echo linux/amd64
    exit 0 ;;
image)
    printf 'docker %s\n' "$*" >>"$FAKE_LOG"
    [[ "$2 $3 $4" == "save --platform linux/amd64" ]] || exit 96
    shift 4
    [[ -z "${FAKE_SAVE_FAIL:-}" ]] || { echo "save failed" >&2; exit 1; }
    printf 'archive:%s\n' "$*"
    exit 0 ;;
exec)
    if [[ "$2" == -i ]]; then
        node="$3"; shift 3
        printf 'import %s %s\n' "$node" "$*" >>"$FAKE_LOG"
        stdin="$(cat)"
        printf 'stdin %s %s\n' "$node" "$stdin" >>"$FAKE_LOG"
        if [[ -n "${FAKE_IMPORT_FAIL:-}" ]]; then
            echo "flag provided but not defined: -discard-unpacked-layers" >&2
            exit 1
        fi
        exit 0
    fi
    node="$2"; shift 2
    printf 'exec %s %s\n' "$node" "$*" >>"$FAKE_LOG"
    [[ "$*" == "containerd config dump" ]] || exit 95
    cat "$FAKE_DUMP"
    exit 0 ;;
esac
exit 94
"#;

fn script_function(source: &str, name: &str) -> String {
    let start = source
        .find(&format!("\n{name}() {{"))
        .unwrap_or_else(|| panic!("{name} must be defined"));
    let body = &source[start + 1..];
    let first_line = body.split_once('\n').expect("function line").0;
    if first_line.trim_end().ends_with('}') {
        return format!("{first_line}\n");
    }
    let end = body.find("\n}\n").expect("function end") + 3;
    body[..end].to_string()
}

struct LoadRun {
    output: std::process::Output,
    log: String,
    workdir_entries: usize,
}

fn run_load_kind_images(nodes: &str, dump: &str, envs: &[(&str, &str)]) -> LoadRun {
    let tmp = tempfile::tempdir().expect("tempdir");
    let bin_dir = tmp.path().join("bin");
    let workdir = tmp.path().join("work");
    fs::create_dir_all(&bin_dir).unwrap();
    fs::create_dir_all(&workdir).unwrap();
    for (name, body) in [("kind", FAKE_KIND), ("docker", FAKE_DOCKER)] {
        let path = bin_dir.join(name);
        fs::write(&path, body).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
        }
    }
    let dump_path = tmp.path().join("containerd-dump.toml");
    fs::write(&dump_path, dump).unwrap();
    let log_path = tmp.path().join("calls.log");
    fs::write(&log_path, "").unwrap();

    let source = fs::read_to_string(script()).expect("read script");
    let mut harness = String::from("set -euo pipefail\n");
    for name in ["log", "die", "kind_node_snapshotter", "load_kind_images"] {
        harness.push_str(&script_function(&source, name));
    }
    harness
        .push_str("load_kind_images ghcr.io/curie-eng/curie-runner:0.10.0 curie-runner:0.10.0\n");

    let path = format!(
        "{}:{}",
        bin_dir.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    let mut command = Command::new("bash");
    command
        .arg("-c")
        .arg(&harness)
        .env("PATH", path)
        .env("WORKDIR", &workdir)
        .env("KIND_CLUSTER", "curie-upgrade-matrix")
        .env("FAKE_CLUSTER", "curie-upgrade-matrix")
        .env("FAKE_NODES", nodes)
        .env("FAKE_DUMP", &dump_path)
        .env("FAKE_LOG", &log_path);
    for (key, value) in envs {
        command.env(key, value);
    }
    let output = command.output().expect("run load_kind_images harness");
    LoadRun {
        output,
        log: fs::read_to_string(&log_path).unwrap(),
        workdir_entries: fs::read_dir(&workdir).unwrap().count(),
    }
}

const DISCARDING_IMPORT: &str = "ctr --namespace=k8s.io images import --all-platforms --digests \
     --snapshotter=overlayfs --discard-unpacked-layers -";

#[test]
fn load_kind_images_streams_a_discarding_import_into_every_node() {
    // #5242: kind load image-archive kept every uncompressed layer blob next
    // to its unpacked snapshot and filled the runner disk.
    let run = run_load_kind_images(
        "curie-upgrade-matrix-control-plane curie-upgrade-matrix-worker",
        KIND_NODE_CONTAINERD_DUMP,
        &[],
    );
    let text = output_text(&run.output);
    assert!(run.output.status.success(), "{text}\n{}", run.log);
    let refs = "ghcr.io/curie-eng/curie-runner:0.10.0 curie-runner:0.10.0";
    for node in [
        "curie-upgrade-matrix-control-plane",
        "curie-upgrade-matrix-worker",
    ] {
        assert!(
            run.log
                .contains(&format!("import {node} {DISCARDING_IMPORT}\n")),
            "{node} must import with the kind argv plus --discard-unpacked-layers\n{}",
            run.log
        );
        assert!(
            run.log.contains(&format!("stdin {node} archive:{refs}\n")),
            "{node} must receive the streamed save of every ref\n{}",
            run.log
        );
        assert!(
            run.log
                .contains(&format!("exec {node} containerd config dump\n")),
            "{node} snapshotter must come from the node's containerd config\n{}",
            run.log
        );
    }
    assert!(
        !run.log.contains("--output") && run.workdir_entries == 0,
        "the save must stream, not leave an archive in WORKDIR\n{}",
        run.log
    );
    assert!(
        run.log
            .lines()
            .filter(|line| line.starts_with("kind "))
            .all(|line| line == "kind get nodes --name curie-upgrade-matrix"),
        "kind must only list nodes, never load\n{}",
        run.log
    );
}

#[test]
fn load_kind_images_refuses_a_failed_import() {
    let run = run_load_kind_images(
        "curie-upgrade-matrix-control-plane",
        KIND_NODE_CONTAINERD_DUMP,
        &[("FAKE_IMPORT_FAIL", "1")],
    );
    assert!(
        !run.output.status.success(),
        "an unsupported flag or failed import must fail the load\n{}",
        run.log
    );
}

#[test]
fn load_kind_images_refuses_a_failed_save() {
    let run = run_load_kind_images(
        "curie-upgrade-matrix-control-plane",
        KIND_NODE_CONTAINERD_DUMP,
        &[("FAKE_SAVE_FAIL", "1")],
    );
    assert!(
        !run.output.status.success(),
        "a failed save must fail the load even though ctr read the stream\n{}",
        run.log
    );
}

#[test]
fn load_kind_images_refuses_a_cluster_without_nodes() {
    let run = run_load_kind_images("", KIND_NODE_CONTAINERD_DUMP, &[]);
    let text = output_text(&run.output);
    assert!(!run.output.status.success(), "{text}");
    assert!(text.contains("has no nodes"), "{text}");
    assert!(!run.log.contains("docker image save"), "{}", run.log);
}

#[test]
fn load_kind_images_refuses_a_node_without_a_cri_snapshotter() {
    let dump = KIND_NODE_CONTAINERD_DUMP.replace("      snapshotter = \"overlayfs\"\n\n", "\n");
    assert!(
        dump.matches("snapshotter = ").count() == 1,
        "only the transfer unpack snapshotter may remain"
    );
    let run = run_load_kind_images("curie-upgrade-matrix-control-plane", &dump, &[]);
    let text = output_text(&run.output);
    assert!(!run.output.status.success(), "{text}");
    assert!(text.contains("no CRI snapshotter"), "{text}");
    assert!(!run.log.contains("import "), "{}", run.log);
}

#[test]
fn matrix_refuses_missing_kind_cluster_before_invoking_dependencies() {
    let output = Command::new("bash")
        .arg(script())
        .env_remove("CURIE_E2E_KIND_CLUSTER")
        .env("CURIE_E2E_NAMESPACE", "test-explicit-context")
        .env("CURIE_E2E_RELEASE", "acme-context")
        .output()
        .expect("run the matrix without a named kind cluster");
    assert!(!output.status.success(), "missing cluster must be refused");
    let text = output_text(&output);
    assert!(
        text.contains("CURIE_E2E_KIND_CLUSTER is required"),
        "{text}"
    );
}
