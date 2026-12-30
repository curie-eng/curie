//! Fast subprocess test matrix for `curie factory quickstart` cluster
//! providers (`k3d`, `k3s`, and `kind`), covering happy paths, reuse,
//! prerequisite checks, failure paths, and confirmation gates with stubbed
//! binaries and isolated `PATH`s (no real cluster startup).
//!
//! Tests in this file:
//! - `k3d_missing_tool_errors_name_the_missing_prerequisite`: missing `k3d`
//!   or `docker` fails upfront with install guidance and invokes nothing.
//!
//! - `k3d_cluster_list_failure_stops_before_create_or_helm`: failing
//!   `k3d cluster list` aborts before creating a cluster or running Helm.
//!
//! - `k3d_cluster_create_failure_stops_before_helm`: failing
//!   `k3d cluster create` aborts before invoking Helm.
//!
//! - `k3d_reuses_existing_cluster_without_running_create`: an existing `k3d`
//!   cluster is reused without re-running `k3d cluster create`.
//!
//! - `k3d_explicit_context_rerun_keeps_gvisor_off_without_k3d_or_kind`:
//!   rerunning with `--context <context>` (`k3d-*`) keeps
//!   `security.gvisor.mode=off` and requires neither `k3d` nor `kind`.
//!
//! - `kind_missing_tool_errors_and_create_failure_stop_before_helm`: missing
//!   `kind` fails upfront and a failing `kind create cluster` stops before
//!   Helm.
//!
//! - `k3s_prerequisite_check_requires_kubectl_and_helm_without_docker_or_kind`:
//!   `k3s` reports missing `helm` without demanding `docker` or `kind`.
//!
//! - `explicit_k3d_and_kind_prompt_interactively_and_stop_on_decline`:
//!   interactive runs with explicit `--cluster-provider k3d` or `kind` print
//!   the exact command, prompt `[y/N]`, and exit cleanly on `n`.
//!
//! - `ambient_kind_context_terminal_decline_stops_and_yes_reaches_helm`:
//!   an ambient `kind-*` context stops on `n` and proceeds to Helm on `y`.
//!
//! - `fresh_install_dry_run_is_unconditional_for_every_provider`: fresh
//!   `--dry-run` plans for `k3s`, `k3d`, and `kind` are unconditional,
//!   leak no fixture credential, and never invoke `helm` or `kubectl`.

use std::fs;
use std::io::{Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

struct ProviderTools {
    root: PathBuf,
    log: PathBuf,
}

impl ProviderTools {
    fn new(tools: &[(&str, &str)]) -> Self {
        let root = std::env::temp_dir().join(format!(
            "curie-quickstart-providers-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        let bin = root.join("bin");
        fs::create_dir_all(&bin).unwrap();
        let log = root.join("tool.log");
        fs::write(&log, "").unwrap();
        for (name, body) in tools {
            let path = bin.join(name);
            fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
            let mut perms = fs::metadata(&path).unwrap().permissions();
            perms.set_mode(0o755);
            fs::set_permissions(&path, perms).unwrap();
        }
        Self { root, log }
    }

    fn bin_dir(&self) -> PathBuf {
        self.root.join("bin")
    }

    fn log(&self) -> String {
        fs::read_to_string(&self.log).unwrap_or_default()
    }
}

impl Drop for ProviderTools {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

struct KubeDir(PathBuf);

impl Drop for KubeDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn kubeconfig(current: &str, extra_contexts: &str) -> (KubeDir, PathBuf) {
    let dir = std::env::temp_dir().join(format!(
        "curie-providers-kube-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    ));
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join("config");
    let current_line = if current.is_empty() {
        "current-context: \"\"".to_string()
    } else {
        format!("current-context: {current}")
    };
    fs::write(
        &path,
        format!(
            "apiVersion: v1\nkind: Config\n{current_line}\ncontexts:\n- name: kind-curie-factory\n  context:\n    cluster: kind\n    user: kind\n{extra_contexts}clusters:\n- name: kind\n  cluster:\n    server: https://127.0.0.1:9\nusers:\n- name: kind\n  user: {{}}\n"
        ),
    )
    .unwrap();
    (KubeDir(dir), path)
}

fn chart() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../charts/curie")
}

fn base_cmd(tools: &ProviderTools, kubeconfig: &Path, args: &[&str]) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_curie"));
    cmd.args(["factory", "quickstart", "--repo", "acme/widgets", "--chart"])
        .arg(chart())
        .args(args)
        .env("KUBECONFIG", kubeconfig)
        .env("CURIE_TOOL_LOG", &tools.log)
        .env("PATH", tools.bin_dir())
        .env("HOME", &tools.root)
        .env_remove("CURIE_CREDENTIALS")
        .env_remove("CURIE_MODEL_CREDENTIALS");
    cmd
}

fn wait_bounded(child: &mut std::process::Child) -> std::process::ExitStatus {
    let started = std::time::Instant::now();
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        if started.elapsed() > Duration::from_secs(20) {
            let _ = child.kill();
            panic!("quickstart did not exit within 20s");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn run_piped_with_env(
    tools: &ProviderTools,
    kubeconfig: &Path,
    args: &[&str],
    extra_env: &[(&str, &str)],
) -> (i32, String, String) {
    let mut cmd = base_cmd(tools, kubeconfig, args);
    for (k, v) in extra_env {
        cmd.env(k, v);
    }
    let mut child = cmd
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let status = wait_bounded(&mut child);
    let mut stdout = String::new();
    let mut stderr = String::new();
    child
        .stdout
        .take()
        .unwrap()
        .read_to_string(&mut stdout)
        .unwrap();
    child
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    (status.code().unwrap_or(1), stdout, stderr)
}

fn run_piped(tools: &ProviderTools, kubeconfig: &Path, args: &[&str]) -> (i32, String, String) {
    run_piped_with_env(tools, kubeconfig, args, &[])
}

fn set_nonblocking(file: &fs::File) {
    let flags = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GETFL) };
    assert!(flags >= 0, "fcntl get");
    let rc = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) };
    assert_eq!(rc, 0, "fcntl set");
}

fn run_on_terminal(
    tools: &ProviderTools,
    kubeconfig: &Path,
    args: &[&str],
    answer: &str,
) -> (i32, String) {
    let mut primary: libc::c_int = -1;
    let mut replica: libc::c_int = -1;
    let rc = unsafe {
        libc::openpty(
            &mut primary,
            &mut replica,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
        )
    };
    assert_eq!(rc, 0, "openpty");
    let primary = unsafe { OwnedFd::from_raw_fd(primary) };
    let replica = unsafe { OwnedFd::from_raw_fd(replica) };
    let stdout_fd = replica.try_clone().unwrap();
    let stderr_fd = replica.try_clone().unwrap();
    let mut child = base_cmd(tools, kubeconfig, args)
        .stdin(Stdio::from(replica))
        .stdout(Stdio::from(stdout_fd))
        .stderr(Stdio::from(stderr_fd))
        .spawn()
        .unwrap();
    let mut primary = fs::File::from(primary);
    set_nonblocking(&primary);
    let mut collected = Vec::new();
    let mut answered = false;
    let started = std::time::Instant::now();
    loop {
        let mut buf = [0u8; 1024];
        match primary.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                collected.extend_from_slice(&buf[..n]);
                if !answered && collected.windows(5).any(|window| window == b"[y/N]") {
                    primary.write_all(answer.as_bytes()).unwrap();
                    let _ = primary.flush();
                    answered = true;
                }
            }
            Err(err)
                if err.kind() == std::io::ErrorKind::WouldBlock
                    || err.raw_os_error() == Some(libc::EIO) =>
            {
                if child.try_wait().unwrap().is_some() {
                    break;
                }
                if started.elapsed() > Duration::from_secs(20) {
                    let _ = child.kill();
                    panic!(
                        "terminal quickstart did not exit within 20s: {}",
                        String::from_utf8_lossy(&collected)
                    );
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            Err(err) => panic!("reading terminal: {err}"),
        }
    }
    let status = wait_bounded(&mut child);
    (
        status.code().unwrap_or(1),
        String::from_utf8_lossy(&collected).into_owned(),
    )
}

const HELM_STUB_FAIL: &str = r#"echo "helm $*" >> "$CURIE_TOOL_LOG"
exit 1"#;

const KUBECTL_STUB: &str = r#"echo "kubectl $*" >> "$CURIE_TOOL_LOG"
exit 1"#;

const DOCKER_STUB: &str = r#"echo "docker $*" >> "$CURIE_TOOL_LOG"
exit 0"#;

/// Verifies that `--cluster-provider k3d` fails during prerequisite checking
/// when either `k3d` or `docker` is missing from `PATH`, names the missing tool
/// (and `k3d`'s install URL), and does not invoke any external binary.
#[test]
fn k3d_missing_tool_errors_name_the_missing_prerequisite() {
    let no_k3d = ProviderTools::new(&[
        ("docker", DOCKER_STUB),
        ("kubectl", KUBECTL_STUB),
        ("helm", HELM_STUB_FAIL),
    ]);
    let (dir, config) = kubeconfig("", "");
    let (code, stdout, stderr) = run_piped(
        &no_k3d,
        &config,
        &["--cluster-provider", "k3d", "--dry-run"],
    );
    let shown = format!("{stdout}\n{stderr}");
    assert_ne!(code, 0, "{shown}");
    assert!(shown.contains("k3d:"), "{shown}");
    assert!(shown.contains("https://k3d.io/"), "{shown}");
    assert!(no_k3d.log().is_empty(), "{}", no_k3d.log());
    drop(dir);

    let no_docker = ProviderTools::new(&[
        ("k3d", "exit 0"),
        ("kubectl", KUBECTL_STUB),
        ("helm", HELM_STUB_FAIL),
    ]);
    let (dir, config) = kubeconfig("", "");
    let (code, stdout, stderr) = run_piped(
        &no_docker,
        &config,
        &["--cluster-provider", "k3d", "--dry-run"],
    );
    let shown = format!("{stdout}\n{stderr}");
    assert_ne!(code, 0, "{shown}");
    assert!(shown.contains("docker:"), "{shown}");
    assert!(no_docker.log().is_empty(), "{}", no_docker.log());
    drop(dir);
}

/// Verifies that if `k3d cluster list` exits nonzero (for example because the
/// Docker daemon is down), quickstart surfaces the list failure and stops
/// before attempting `k3d cluster create` or `helm`.
#[test]
fn k3d_cluster_list_failure_stops_before_create_or_helm() {
    let tools = ProviderTools::new(&[
        ("docker", DOCKER_STUB),
        (
            "k3d",
            r#"echo "k3d $*" >> "$CURIE_TOOL_LOG"
if [ "$1" = "cluster" ] && [ "$2" = "list" ]; then
  echo "docker daemon unavailable" >&2
  exit 1
fi
exit 0"#,
        ),
        ("kubectl", KUBECTL_STUB),
        ("helm", HELM_STUB_FAIL),
    ]);
    let (dir, config) = kubeconfig("", "");
    let (code, stdout, stderr) = run_piped_with_env(
        &tools,
        &config,
        &["--cluster-provider", "k3d"],
        &[("CURIE_CREDENTIALS", "sk-or-test-placeholder")],
    );
    let shown = format!("{stdout}\n{stderr}");
    assert_ne!(code, 0, "{shown}");
    assert!(shown.contains("k3d cluster list failed"), "{shown}");
    let log = tools.log();
    assert!(!log.contains("k3d cluster create"), "{log}");
    assert!(!log.contains("helm"), "{log}");
    drop(dir);
}

/// Verifies that when `k3d cluster create` fails, quickstart reports the
/// `Creating k3d cluster failed` step error and never proceeds to `helm`.
#[test]
fn k3d_cluster_create_failure_stops_before_helm() {
    let tools = ProviderTools::new(&[
        ("docker", DOCKER_STUB),
        (
            "k3d",
            r#"echo "k3d $*" >> "$CURIE_TOOL_LOG"
if [ "$1" = "cluster" ] && [ "$2" = "list" ]; then
  exit 0
fi
if [ "$1" = "cluster" ] && [ "$2" = "create" ]; then
  echo "port already allocated" >&2
  exit 1
fi
exit 0"#,
        ),
        ("kubectl", KUBECTL_STUB),
        ("helm", HELM_STUB_FAIL),
    ]);
    let (dir, config) = kubeconfig("", "");
    let (code, stdout, stderr) = run_piped_with_env(
        &tools,
        &config,
        &["--cluster-provider", "k3d"],
        &[("CURIE_CREDENTIALS", "sk-or-test-placeholder")],
    );
    let shown = format!("{stdout}\n{stderr}");
    assert_ne!(code, 0, "{shown}");
    assert!(shown.contains("Creating k3d cluster failed"), "{shown}");
    let log = tools.log();
    assert!(log.contains("k3d cluster create curie-factory"), "{log}");
    assert!(!log.contains("helm"), "{log}");
    drop(dir);
}

/// Verifies that when `k3d cluster list --no-headers` already includes the
/// target cluster name, quickstart reuses it (skipping `k3d cluster create`)
/// while still keeping `--set security.gvisor.mode=off`.
#[test]
fn k3d_reuses_existing_cluster_without_running_create() {
    let tools = ProviderTools::new(&[
        ("docker", DOCKER_STUB),
        (
            "k3d",
            r#"echo "k3d $*" >> "$CURIE_TOOL_LOG"
if [ "$1" = "cluster" ] && [ "$2" = "list" ]; then
  echo "curie-factory   1/1   0/0   true"
  exit 0
fi
exit 1"#,
        ),
        ("kubectl", KUBECTL_STUB),
        ("helm", HELM_STUB_FAIL),
    ]);
    let (dir, config) = kubeconfig("", "");
    let (code, stdout, stderr) =
        run_piped(&tools, &config, &["--cluster-provider", "k3d", "--dry-run"]);
    let shown = format!("{stdout}\n{stderr}");
    assert_eq!(code, 0, "{shown}");
    assert!(
        stdout.contains("k3d cluster curie-factory already exists"),
        "{shown}"
    );
    assert!(!stdout.contains("k3d cluster create"), "{shown}");
    assert!(stdout.contains("--set security.gvisor.mode=off"), "{shown}");
    assert!(
        !tools.log().contains("k3d cluster create"),
        "{}",
        tools.log()
    );
    drop(dir);
}

/// Verifies that a rerun targeting an existing `--context <context>` (`k3d-*`)
/// needs only `kubectl` and `helm` (no `k3d`, `kind`, or `docker`), skips
/// cluster creation, and still passes `--set security.gvisor.mode=off`.
#[test]
fn k3d_explicit_context_rerun_keeps_gvisor_off_without_k3d_or_kind() {
    let context = "k3d-curie-factory";
    let tools = ProviderTools::new(&[("kubectl", KUBECTL_STUB), ("helm", HELM_STUB_FAIL)]);
    let (dir, config) = kubeconfig(
        "",
        &format!("- name: {context}\n  context:\n    cluster: k3d\n    user: k3d\n"),
    );
    let (code, stdout, stderr) = run_piped(&tools, &config, &["--context", context, "--dry-run"]);
    let shown = format!("{stdout}\n{stderr}");
    assert_eq!(code, 0, "{shown}");
    assert!(!stdout.contains("k3d cluster create"), "{shown}");
    assert!(stdout.contains("--set security.gvisor.mode=off"), "{shown}");
    drop(dir);
}

/// Verifies that `--cluster-provider kind` fails upfront when `kind` is
/// missing from `PATH`, and that a failing `kind create cluster` reports
/// `Creating kind cluster failed` without invoking `helm`.
#[test]
fn kind_missing_tool_errors_and_create_failure_stop_before_helm() {
    let no_kind = ProviderTools::new(&[
        ("docker", DOCKER_STUB),
        ("kubectl", KUBECTL_STUB),
        ("helm", HELM_STUB_FAIL),
    ]);
    let (dir, config) = kubeconfig("", "");
    let (code, stdout, stderr) = run_piped(
        &no_kind,
        &config,
        &["--cluster-provider", "kind", "--dry-run"],
    );
    let shown = format!("{stdout}\n{stderr}");
    assert_ne!(code, 0, "{shown}");
    assert!(shown.contains("kind:"), "{shown}");
    assert!(no_kind.log().is_empty(), "{}", no_kind.log());
    drop(dir);

    let tools = ProviderTools::new(&[
        ("docker", DOCKER_STUB),
        (
            "kind",
            r#"echo "kind $*" >> "$CURIE_TOOL_LOG"
if [ "$1" = "get" ] && [ "$2" = "clusters" ]; then
  exit 0
fi
if [ "$1" = "create" ]; then
  echo "node image pull failed" >&2
  exit 1
fi
exit 0"#,
        ),
        ("kubectl", KUBECTL_STUB),
        ("helm", HELM_STUB_FAIL),
    ]);
    let (dir, config) = kubeconfig("", "");
    let (code, stdout, stderr) = run_piped_with_env(
        &tools,
        &config,
        &["--cluster-provider", "kind"],
        &[("CURIE_CREDENTIALS", "sk-or-test-placeholder")],
    );
    let shown = format!("{stdout}\n{stderr}");
    assert_ne!(code, 0, "{shown}");
    assert!(shown.contains("Creating kind cluster failed"), "{shown}");
    assert!(!tools.log().contains("helm"), "{}", tools.log());
    drop(dir);
}

/// Verifies that `--cluster-provider k3s` reports missing `helm` without
/// demanding `docker` or `kind` on `PATH`.
#[test]
fn k3s_prerequisite_check_requires_kubectl_and_helm_without_docker_or_kind() {
    let no_helm = ProviderTools::new(&[
        ("curl", "exit 0"),
        ("sh", "exit 0"),
        ("kubectl", KUBECTL_STUB),
    ]);
    let (dir, config) = kubeconfig("", "");
    let (code, stdout, stderr) = run_piped(
        &no_helm,
        &config,
        &["--cluster-provider", "k3s", "--dry-run"],
    );
    let shown = format!("{stdout}\n{stderr}");
    assert_ne!(code, 0, "{shown}");
    assert!(shown.contains("helm:"), "{shown}");
    assert!(!shown.contains("docker:"), "{shown}");
    assert!(!shown.contains("kind:"), "{shown}");
    drop(dir);
}

/// Verifies that interactive PTY runs still print the exact create command and
/// prompt `[y/N]` even when `--cluster-provider k3d` or `kind` is explicit,
/// and exit with status 2 without invoking the provider or `helm` on `n`.
#[test]
fn explicit_k3d_and_kind_prompt_interactively_and_stop_on_decline() {
    let tools = ProviderTools::new(&[
        ("docker", DOCKER_STUB),
        ("k3d", r#"echo "k3d $*" >> "$CURIE_TOOL_LOG"; exit 0"#),
        ("kind", r#"echo "kind $*" >> "$CURIE_TOOL_LOG"; exit 0"#),
        ("kubectl", KUBECTL_STUB),
        ("helm", HELM_STUB_FAIL),
    ]);
    let (dir, config) = kubeconfig("", "");
    for (provider, expected_cmd) in [
        ("k3d", "k3d cluster create curie-factory"),
        ("kind", "kind create cluster --name curie-factory"),
    ] {
        let (code, shown) =
            run_on_terminal(&tools, &config, &["--cluster-provider", provider], "n\n");
        assert_eq!(code, 2, "{provider}: {shown}");
        assert!(shown.contains(expected_cmd), "{provider}: {shown}");
        assert!(shown.contains("[y/N]"), "{provider}: {shown}");
    }
    assert!(tools.log().is_empty(), "{}", tools.log());
    drop(dir);
}

/// Verifies that an ambient `kind-*` `current-context` on an interactive
/// terminal prompts `[y/N]`, stops before `helm` on `n`, and proceeds to
/// `helm` on `y`.
#[test]
fn ambient_kind_context_terminal_decline_stops_and_yes_reaches_helm() {
    let tools = ProviderTools::new(&[("kubectl", KUBECTL_STUB), ("helm", HELM_STUB_FAIL)]);
    let (dir, config) = kubeconfig("kind-curie-factory", "");
    let (code, shown) = run_on_terminal(&tools, &config, &[], "n\n");
    assert_eq!(code, 2, "{shown}");
    assert!(shown.contains("[y/N]"), "{shown}");
    assert!(shown.contains("--context kind-curie-factory"), "{shown}");
    assert!(tools.log().is_empty(), "{}", tools.log());

    let (code, shown) = run_on_terminal(&tools, &config, &[], "y\n");
    assert_ne!(code, 0, "{shown}");
    assert!(shown.contains("[y/N]"), "{shown}");
    assert!(
        tools.log().contains("helm"),
        "expected yes to reach helm: {} {shown}",
        tools.log()
    );
    drop(dir);
}

/// Mirrors #4626's fresh-install invariant across all three providers (`k3s`,
/// `k3d`, and `kind`): with no existing context, `--dry-run` emits an
/// unconditional plan (no `"not read under --dry-run"` or `"otherwise:"`),
/// selects the expected default model (`claude-sonnet-5-5` for `sk-ant-*`),
/// never leaks the fixture credential, and never invokes `helm` or `kubectl`.
#[test]
fn fresh_install_dry_run_is_unconditional_for_every_provider() {
    let fixture_key = "sk-ant-fixture-secret-value";
    for (provider, tools, expected_create, expected_context) in [
        (
            "k3s",
            ProviderTools::new(&[
                ("curl", "exit 0"),
                ("sh", "exit 0"),
                ("kubectl", KUBECTL_STUB),
                ("helm", HELM_STUB_FAIL),
            ]),
            "get.k3s.io",
            "default",
        ),
        (
            "k3d",
            ProviderTools::new(&[
                ("docker", DOCKER_STUB),
                ("k3d", r#"echo "k3d $*" >> "$CURIE_TOOL_LOG"; exit 0"#),
                ("kubectl", KUBECTL_STUB),
                ("helm", HELM_STUB_FAIL),
            ]),
            "k3d cluster create curie-factory",
            "k3d-curie-factory",
        ),
        (
            "kind",
            ProviderTools::new(&[
                ("docker", DOCKER_STUB),
                ("kind", r#"echo "kind $*" >> "$CURIE_TOOL_LOG"; exit 0"#),
                ("kubectl", KUBECTL_STUB),
                ("helm", HELM_STUB_FAIL),
            ]),
            "kind create cluster --name curie-factory",
            "kind-curie-factory",
        ),
    ] {
        let (dir, config) = kubeconfig("", "");
        let (code, stdout, stderr) = run_piped_with_env(
            &tools,
            &config,
            &["--cluster-provider", provider, "--dry-run"],
            &[("CURIE_CREDENTIALS", fixture_key)],
        );
        let shown = format!("{stdout}\n{stderr}");
        assert_eq!(code, 0, "{provider}: {shown}");
        assert!(
            !shown.contains(fixture_key),
            "{provider} leaked fixture credential"
        );
        assert!(
            !stdout.contains("not read under --dry-run"),
            "{provider}: {shown}"
        );
        assert!(!stdout.contains("otherwise:"), "{provider}: {shown}");
        assert!(
            stdout.contains(expected_create),
            "{provider}: missing {expected_create:?} in {shown}"
        );
        let ups: Vec<&str> = stdout
            .lines()
            .filter(|line| line.starts_with("curie cluster up "))
            .collect();
        assert_eq!(ups.len(), 1, "{provider}: {shown}");
        assert!(
            ups[0].contains(&format!("--context {expected_context}")),
            "{provider}: {}",
            ups[0]
        );
        assert!(
            ups[0].contains("--set security.gvisor.mode=off"),
            "{provider}: {}",
            ups[0]
        );
        assert!(
            ups[0].contains("--model claude-sonnet-5-5"),
            "{provider}: {}",
            ups[0]
        );
        let log = tools.log();
        assert!(!log.contains("helm"), "{provider}: {log}");
        assert!(!log.contains("kubectl"), "{provider}: {log}");
        drop(dir);
    }
}
