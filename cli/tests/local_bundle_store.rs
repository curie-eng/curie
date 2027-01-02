//! Which store holds a local stack's agent bundles (#6323 follow-up).
//!
//! `curie local up` keeps bundles on the local filesystem by default. A stack
//! from a release that kept them in RustFS must stay on RustFS, or its deployed
//! agents lose their bundles on upgrade. Observed through the built binary with
//! a `docker` stub first on PATH, which answers the volume questions and records
//! each compose child with the object store it was given.

use crate::support::executable as test_executable;

use std::fs;
use std::path::Path;
use std::process::{Command, Output};

/// `LEGACY_BUNDLES` is what the read of both volumes answers. `VOLUMES` lists
/// the volumes that exist.
const DOCKER: &str = r#"#!/bin/sh
if [ "$1" = volume ] && [ "$2" = inspect ]; then
  case " $VOLUMES " in *" $3 "*) echo '[{}]'; exit 0;; esac
  echo "Error response from daemon: get $3: no such volume" >&2
  exit 1
fi
if [ "$1" = run ]; then
  echo "run $*" >> "$DOCKER_LOG"
  [ "$LEGACY_BUNDLES" = fail ] && { echo 'pull failed' >&2; exit 125; }
  echo "$LEGACY_BUNDLES"
  exit 0
fi
if [ "$1" = compose ]; then
  echo "store=${CURIE_OBJECT_STORE:-default} $*" >> "$DOCKER_LOG"
fi
exit 0
"#;

struct Stack<'a> {
    volumes: &'a str,
    legacy_bundles: &'a str,
    object_store: Option<&'a str>,
}

fn run(stack: &Stack<'_>, args: &[&str]) -> (Output, String) {
    let temp = tempfile::tempdir().expect("create temporary directory");
    let tools = temp.path().join("tools");
    fs::create_dir(&tools).expect("create tools directory");
    test_executable::install_in(&tools, "docker", DOCKER);
    let compose_file = Path::new(env!("CARGO_MANIFEST_DIR")).join("../compose.dev.yaml");
    let log = temp.path().join("docker.log");
    let mut paths = vec![tools];
    paths.extend(std::env::split_paths(
        &std::env::var_os("PATH").unwrap_or_default(),
    ));
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_curie"));
    cmd.current_dir(temp.path())
        .args(["--color=never", "local"])
        .args(args)
        .arg("-f")
        .arg(compose_file)
        .env("PATH", std::env::join_paths(paths).expect("join PATH"))
        .env("LC_ALL", "C")
        .env("CURIE_CONFIG_DIR", temp.path().join("config"))
        .env("DOCKER_LOG", &log)
        .env("VOLUMES", stack.volumes)
        .env("LEGACY_BUNDLES", stack.legacy_bundles)
        .env_remove("CURIE_OBJECT_STORE")
        .env_remove("COMPOSE_FILE")
        .env_remove("COMPOSE_PROJECT_NAME");
    if let Some(store) = stack.object_store {
        cmd.env("CURIE_OBJECT_STORE", store);
    }
    let output = cmd.output().expect("run curie local");
    (output, fs::read_to_string(&log).unwrap_or_default())
}

fn text(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned() + &String::from_utf8_lossy(&output.stderr)
}

const UPGRADED: Stack<'static> = Stack {
    volumes: "curie_rustfs_data",
    legacy_bundles: "s3",
    object_store: None,
};

#[test]
fn an_upgraded_stack_keeps_its_bundles_in_rustfs_on_every_verb() {
    for args in [
        &["up"][..],
        &["rebuild", "curie-worker"],
        &[
            "comms",
            "--slack",
            "--app-token",
            "xapp-placeholder",
            "--bot-token",
            "xoxb-placeholder",
        ],
        &["comms", "--slack", "--disconnect"],
    ] {
        let (output, log) = run(&UPGRADED, args);
        assert!(output.status.success(), "{args:?}: {}", text(&output));
        let started: Vec<&str> = log
            .lines()
            .filter(|line| line.starts_with("store=") && line.contains(" up -d"))
            .collect();
        assert!(!started.is_empty(), "{args:?}: no compose up in {log}");
        for line in started {
            assert!(line.starts_with("store=s3 "), "{args:?}: {line}");
            assert!(line.contains("--profile storage"), "{args:?}: {line}");
        }
    }
    let (output, _) = run(&UPGRADED, &["up"]);
    let shown = text(&output);
    assert!(shown.contains("RustFS S3"), "{shown}");
    assert!(
        !shown.contains("Bundles use the local filesystem store"),
        "{shown}"
    );
}

#[test]
fn a_fresh_or_light_stack_stays_on_the_filesystem_store() {
    for stack in [
        // A fresh install asks for nothing but the volume name.
        Stack {
            volumes: "",
            legacy_bundles: "s3",
            object_store: None,
        },
        // RustFS runs for Langfuse only, or both stores hold bundles.
        Stack {
            volumes: "curie_rustfs_data curie_curie_bundles",
            legacy_bundles: "filesystem",
            object_store: None,
        },
        // An explicit choice is the operator's.
        Stack {
            object_store: Some("filesystem"),
            ..UPGRADED
        },
    ] {
        let (output, log) = run(&stack, &["up"]);
        let shown = text(&output);
        assert!(output.status.success(), "{shown}");
        assert!(!log.contains("store=s3"), "{log}");
        assert!(!log.contains("--profile storage"), "{log}");
        assert!(
            shown.contains("Bundles use the local filesystem store"),
            "{shown}"
        );
        if stack.volumes.is_empty() || stack.object_store.is_some() {
            assert!(!log.contains("run "), "an unneeded container ran: {log}");
        }
    }
}

#[test]
fn choosing_s3_starts_the_storage_service_without_observability() {
    let stack = Stack {
        volumes: "",
        legacy_bundles: "filesystem",
        object_store: Some("s3"),
    };
    let (output, log) = run(&stack, &["up"]);
    let shown = text(&output);
    assert!(output.status.success(), "{shown}");
    assert!(log.contains("store=s3 "), "{log}");
    assert!(log.contains("--profile storage"), "{log}");
    assert!(!log.contains("--profile observability"), "{log}");
    assert!(shown.contains("RustFS S3"), "{shown}");
    assert!(
        !shown.contains("Bundles use the local filesystem store"),
        "{shown}"
    );
}

#[test]
fn an_unreadable_old_store_stops_the_start_and_names_the_choice() {
    let stack = Stack {
        legacy_bundles: "fail",
        ..UPGRADED
    };
    let (output, log) = run(&stack, &["up"]);
    let shown = text(&output);
    assert!(!output.status.success(), "{shown}");
    assert!(shown.contains("CURIE_OBJECT_STORE"), "{shown}");
    assert!(!log.contains(" up -d"), "the stack was started: {log}");
}
