//! #4017: `cluster down` bounds the owned-namespace sweep and, when that wait
//! expires, names a remaining object instead of clearing finalizers (#707,
//! #767, #768).
//!
//! Each PATH-mutating test holds `support::ENV_LOCK` for the whole case,
//! including the extension-timing environment, so parallel tests cannot race
//! on PATH. The sync test below builds argv only and never touches PATH. It
//! is the #4017 fix pin. The #5735 pin is
//! `cluster_down_extends_for_controller_owned_residue`.

use crate::support::executable as test_executable;

use std::ffi::OsString;
use std::fs;
#[cfg(target_os = "linux")]
use std::os::fd::{FromRawFd, OwnedFd, RawFd};
use std::os::unix::io::AsRawFd;
use std::path::Path;
#[cfg(target_os = "linux")]
use std::sync::{Arc, Mutex};

use curie::exit::{classify, ExitClass};
use curie::ops::{down, down_commands, ClusterDownOutput, CommonOpts, DownOpts};

/// Prepend `dir` to the current process PATH so its fake binaries win resolution.
fn prepend_path(dir: &Path) {
    let existing = std::env::var_os("PATH").unwrap_or_default();
    let mut paths = vec![dir.to_path_buf()];
    paths.extend(std::env::split_paths(&existing));
    let joined = std::env::join_paths(paths).expect("join PATH");
    std::env::set_var("PATH", joined);
}

const EXTENSION_INTERVAL_ENV: &str = "CURIE_NAMESPACE_SWEEP_EXTENSION_INTERVAL_MS";
const EXTENSION_DEADLINE_ENV: &str = "CURIE_NAMESPACE_SWEEP_EXTENSION_DEADLINE_MS";

fn set_extension_timing(interval_ms: u64, deadline_ms: u64) {
    std::env::set_var(EXTENSION_INTERVAL_ENV, interval_ms.to_string());
    std::env::set_var(EXTENSION_DEADLINE_ENV, deadline_ms.to_string());
}

fn clear_extension_timing() {
    std::env::remove_var(EXTENSION_INTERVAL_ENV);
    std::env::remove_var(EXTENSION_DEADLINE_ENV);
}

/// Holds `support::ENV_LOCK` for the whole case, so parallel tests cannot race
/// on PATH. It restores PATH and the extension-timing environment, including
/// on panic, before it releases the lock.
struct RestoredProcessEnv {
    path: Option<OsString>,
    _lock: tokio::sync::MutexGuard<'static, ()>,
}

impl RestoredProcessEnv {
    async fn locked(interval_ms: u64, deadline_ms: u64) -> Self {
        let lock = crate::support::ENV_LOCK.lock().await;
        let path = std::env::var_os("PATH");
        set_extension_timing(interval_ms, deadline_ms);
        Self { path, _lock: lock }
    }

    /// Restore PATH to the exact value captured when the lock was taken.
    fn restore_now(&self) {
        match &self.path {
            Some(p) => std::env::set_var("PATH", p),
            None => std::env::remove_var("PATH"),
        }
    }
}

impl Drop for RestoredProcessEnv {
    fn drop(&mut self) {
        self.restore_now();
        clear_extension_timing();
    }
}

fn api_resource_calls(logged: &str) -> usize {
    logged
        .lines()
        .filter(|line| line.split_whitespace().next() == Some("api-resources"))
        .count()
}

fn resource_gets(logged: &str, resource: &str) -> usize {
    logged
        .lines()
        .filter(|line| {
            let args: Vec<&str> = line.split_whitespace().collect();
            args.first() == Some(&"get") && args.get(1) == Some(&resource)
        })
        .count()
}

fn labeled_namespace_lists(logged: &str) -> usize {
    logged
        .lines()
        .filter(|line| {
            let args: Vec<&str> = line.split_whitespace().collect();
            args.first() == Some(&"get")
                && args.get(1) == Some(&"namespace")
                && args.contains(&"-l")
        })
        .count()
}

fn down_opts() -> DownOpts {
    DownOpts {
        common: CommonOpts {
            namespace: "agent-ns".into(),
            release: "prod-release".into(),
            dry_run: false,
        },
        yes: true,
    }
}

const PRESENT_NAMESPACE: &str = r#"{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"agent-ns","labels":{},"uid":"uid-agent-ns","resourceVersion":"17"}}"#;

const TERMINATING_NAMESPACE_LIST: &str = r#"{"apiVersion":"v1","kind":"List","items":[{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"agent-ns","deletionTimestamp":"2026-01-01T00:00:00Z"},"status":{"phase":"Terminating","conditions":[{"type":"NamespaceFinalizersRemaining","status":"True"}]}}]}"#;

const HOLD_CONFIGMAP_LIST: &str = r#"{"apiVersion":"v1","kind":"List","items":[{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"hold","namespace":"agent-ns"}}]}"#;

const HELM_OK: &str = "#!/bin/sh\necho 'release uninstalled'\nexit 0\n";

const HELM_FORBIDDEN: &str = "#!/bin/sh\necho 'Error: uninstall: namespaces is forbidden: User \"x\" cannot delete resource \"namespaces\"' >&2\nexit 1\n";

const EMPTY_LIST: &str = r#"{"apiVersion":"v1","kind":"List","items":[]}"#;

/// A delete whose wait expires.
const DELETE_TIMED_OUT: &str =
    "echo 'error: timed out waiting for the condition on namespaces/agent-ns' >&2\nexit 1";

/// The same expiry, with the message also appended to the argv log.
const DELETE_TIMED_OUT_LOGGED: &str = "echo 'error: timed out waiting for the condition on namespaces/agent-ns' | tee -a \"$argv\" >&2\nexit 1";

const STANDARD_API: &str = "printf '%s\\n' events endpoints endpointslices configmaps\nexit 0";

const REJECT_LIST: &str = "echo 'error: the server rejected the list' >&2\nexit 1";

/// Rewrites each canned object into the namespace named by `-n`.
const SED_NAMESPACE: &str = r#"sed "s/\"namespace\":\"agent-ns\"/\"namespace\":\"$ns\"/""#;

const STANDARD_RESOURCES: [(&str, &str); 4] = [
    ("events", EVENT_LIST),
    ("endpoints", ENDPOINTS_LIST),
    ("endpointslices", ENDPOINTSLICE_LIST),
    ("configmaps", ROOT_CA_LIST),
];

/// Writes a canned reply into `dir` and returns its path.
fn put(dir: &Path, name: &str, json: &str) -> String {
    let path = dir.join(name);
    fs::write(&path, json).expect("write fixture");
    path.display().to_string()
}

/// Writes a canned reply into `dir` and returns shell that prints it and exits.
fn serve(dir: &Path, name: &str, json: &str) -> String {
    format!("cat '{}'\nexit 0", put(dir, name, json))
}

/// Shell for a `kubectl get <resource>` handler per item, each printing its canned reply.
fn gets(dir: &Path, view: &str, items: &[(&str, &str)]) -> String {
    items
        .iter()
        .map(|(resource, json)| {
            let path = put(dir, &format!("{resource}.json"), json);
            format!("if [ \"$1\" = get ] && [ \"$2\" = {resource} ]; then\n  {view} '{path}'\n  exit 0\nfi\n")
        })
        .collect()
}

/// `get` handler for any namespace read, labeled or not.
fn any_namespace(body: &str) -> String {
    format!("if [ \"$1\" = get ] && [ \"$2\" = namespace ]; then\n  {body}\nfi\n")
}

/// Shell that sets `$n` to the number of earlier labeled namespace lists, then runs `rules`.
fn counted(dir: &Path, rules: &str) -> String {
    let count = dir.join("list-count").display().to_string();
    format!("n=0\nif [ -f '{count}' ]; then\n  n=$(wc -l < '{count}' | tr -d ' ')\nfi\nprintf '\\n' >> '{count}'\n{rules}")
}

/// Installs the helm and kubectl stubs shared by every case and returns the
/// kubectl argv log, which holds each call's arguments only when `log` is set.
/// `delete`, `ns_list` and `api` are shell bodies for the
/// namespace delete, the labeled namespace list and `api-resources`; `gets`
/// holds the per-resource `get` handlers.
fn install_stubs(
    dir: &Path,
    log: bool,
    helm: &str,
    delete: &str,
    ns_list: &str,
    api: &str,
    gets: &str,
) -> std::path::PathBuf {
    let argv_log = dir.join("kubectl-argv.log");
    let present = put(dir, "present.json", PRESENT_NAMESPACE);
    test_executable::install_in(dir, "helm", helm);
    test_executable::install_in(
        dir,
        "kubectl",
        &format!(
            r#"#!/bin/sh
argv='{argv}'
{log_line}
ns=""
prev=""
for arg in "$@"; do
  if [ "$prev" = -n ]; then
    ns=$arg
  fi
  prev=$arg
done
if [ "$1" = get ] && [ "$2" = namespace ] && [ "$3" = agent-ns ]; then
  cat '{present}'
  exit 0
fi
if [ "$1" = get ] && [ "$2" = jobs ]; then
  printf '%s\n' '{EMPTY_LIST}'
  exit 0
fi
if [ "$1" = delete ]; then
  {delete}
fi
if [ "$1" = get ] && [ "$2" = namespace ]; then
  for arg in "$@"; do
    if [ "$arg" = -l ]; then
      {ns_list}
    fi
  done
fi
if [ "$1" = api-resources ]; then
  {api}
fi
{gets}echo "unexpected kubectl $*" >&2
exit 1
"#,
            argv = argv_log.display(),
            log_line = if log {
                r#"printf '%s\n' "$*" >> "$argv""#
            } else {
                ":"
            },
        ),
    );
    argv_log
}

/// `empty_on_fourth` makes the fourth labeled namespace list empty. The first
/// list is the initial diagnosis and the next three are extension polls.
fn install_qualifying_kubectl(dir: &Path, empty_on_fourth: bool) -> std::path::PathBuf {
    let qualifying = serve(dir, "qualifying.json", QUALIFYING_NAMESPACE_LIST);
    let ns_list = if empty_on_fourth {
        counted(
            dir,
            &format!("if [ \"$n\" -ge 3 ]; then\n  printf '%s\\n' '{EMPTY_LIST}'\n  exit 0\nfi\n{qualifying}"),
        )
    } else {
        qualifying
    };
    install_stubs(
        dir,
        true,
        HELM_OK,
        DELETE_TIMED_OUT_LOGGED,
        &ns_list,
        STANDARD_API,
        &gets(dir, "cat", &STANDARD_RESOURCES),
    )
}

fn assert_transient(err: &anyhow::Error) {
    let (class, _fix) = classify(err);
    assert_eq!(class, ExitClass::Transient, "{err}");
    assert_eq!(class.code(), 3);
}

fn assert_never_forced(logged: &str) {
    assert!(!logged.contains("finalize"), "{logged}");
    assert!(!logged.contains("--force"), "{logged}");
}

/// #4017 fix pin: the public sweep argv carries a 300s bound and still refuses
/// to clear finalizers or force the delete. This test does not change PATH.
#[test]
fn sweep_command_carries_300s_timeout() {
    let opts = DownOpts {
        common: CommonOpts {
            namespace: "agent-ns".into(),
            release: "prod-release".into(),
            dry_run: false,
        },
        yes: true,
    };
    let cmds = down_commands(&opts.common);
    let sweep = cmds[1].display();
    assert!(sweep.contains("--timeout=300s"), "{sweep}");
    assert!(
        sweep.contains("curietech.ai/created-by=prod-release,curietech.ai/created-in=agent-ns"),
        "{sweep}"
    );
    assert!(sweep.contains("--ignore-not-found"), "{sweep}");
    assert!(!sweep.contains("finalize"), "{sweep}");
    assert!(!sweep.contains("--force"), "{sweep}");
}

#[tokio::test]
async fn cluster_down_names_a_remaining_configmap_and_exits_transient() {
    // A mistaken extension must fail this control in well under five minutes.
    let env = RestoredProcessEnv::locked(30, 400).await;

    // Scenario A: the sweep wait expires and a ConfigMap named hold is still
    // in the terminating namespace. The product must say so and exit 3, and
    // must not finalize or force the delete.
    let dir_a = tempfile::tempdir().expect("tempdir");
    let argv_log = install_stubs(
        dir_a.path(),
        true,
        HELM_OK,
        DELETE_TIMED_OUT,
        &serve(dir_a.path(), "terminating.json", TERMINATING_NAMESPACE_LIST),
        "echo configmaps\nexit 0",
        &gets(dir_a.path(), "cat", &[("configmaps", HOLD_CONFIGMAP_LIST)]),
    );
    prepend_path(dir_a.path());

    let err = down(down_opts())
        .await
        .expect_err("a sweep that times out with a namespace left is an incomplete teardown");
    let (class, _fix) = classify(&err);
    assert_eq!(
        class,
        ExitClass::Transient,
        "a bounded wait that expires is retryable (exit 3)"
    );
    assert_eq!(class.code(), 3);
    let shown = err.to_string();
    assert!(
        shown.contains("hold"),
        "the message must name the remaining object: {shown}"
    );
    assert!(
        shown.contains("agent-ns"),
        "the message must name the namespace: {shown}"
    );
    assert!(
        shown.contains("Terminating"),
        "the message must name the phase: {shown}"
    );
    let logged = fs::read_to_string(&argv_log).expect("read kubectl argv log");
    assert!(
        logged.contains("--timeout=300s"),
        "the sweep argv must carry the bound: {logged}"
    );
    assert!(
        !logged.contains("finalize"),
        "the sweep must not clear finalizers: {logged}"
    );
    assert!(
        !logged.contains("--force"),
        "the sweep must not force the delete: {logged}"
    );
    assert!(
        shown.contains("waited 300s"),
        "a non-qualifying hold keeps the 300s wording: {shown}"
    );
    assert!(
        !shown.contains("waited 600s"),
        "a non-qualifying hold must not report the extension: {shown}"
    );
    assert_eq!(
        labeled_namespace_lists(&logged),
        1,
        "a non-qualifying hold must not poll the extension: {logged}"
    );

    // Scenario B: a delete that finishes is not a wait expiry, so the product
    // must not inventory remaining objects.
    env.restore_now();
    let dir_b = tempfile::tempdir().expect("tempdir");
    let marker = dir_b.path().join("api-resources-called");
    install_stubs(
        dir_b.path(),
        false,
        HELM_OK,
        "printf '%s\\n' 'namespace \"agent-ns\" deleted'\nexit 0",
        ":",
        &format!("touch '{}'\nexit 0", marker.display()),
        "",
    );
    prepend_path(dir_b.path());

    down(down_opts())
        .await
        .expect("a finished namespace delete is a complete teardown");
    assert!(
        !marker.exists(),
        "a successful sweep must not inventory remaining objects"
    );

    // Scenario C: an immediate RBAC refusal is not a 300s wait. Namespaces
    // may still be present, and the exit stays a permanent failure (#767).
    env.restore_now();
    let dir_c = tempfile::tempdir().expect("tempdir");
    install_stubs(
        dir_c.path(),
        false,
        HELM_OK,
        "echo 'Error: namespaces is forbidden: User \"x\" cannot delete resource \"namespaces\"' >&2\nexit 1",
        ":",
        ":",
        &any_namespace(&serve(
            dir_c.path(),
            "terminating.json",
            TERMINATING_NAMESPACE_LIST,
        )),
    );
    prepend_path(dir_c.path());
    let err = down(down_opts())
        .await
        .expect_err("a forbidden sweep is an incomplete teardown");
    let (class, _fix) = classify(&err);
    assert_eq!(
        class,
        ExitClass::Failure,
        "an immediate RBAC refusal stays a permanent failure: {}",
        err
    );
    assert_eq!(class.code(), 1);
    assert!(
        !err.to_string().contains("waited 300s"),
        "an immediate refusal must not claim the wait expired: {err}"
    );

    // Scenario D: the sweep reports a wait expiry, then the namespace is
    // already gone. That is success, not a permanent failure.
    env.restore_now();
    let dir_d = tempfile::tempdir().expect("tempdir");
    install_stubs(
        dir_d.path(),
        false,
        HELM_OK,
        DELETE_TIMED_OUT,
        ":",
        ":",
        &any_namespace(&format!("printf '%s\\n' '{EMPTY_LIST}'\nexit 0")),
    );
    prepend_path(dir_d.path());
    down(down_opts())
        .await
        .expect("a wait expiry that leaves no namespace is a completed teardown");

    // Scenario E: a permanent helm failure keeps exit 1 even when the sweep
    // wait expires and a namespace remains (#767).
    env.restore_now();
    let dir_e = tempfile::tempdir().expect("tempdir");
    install_stubs(
        dir_e.path(),
        false,
        HELM_FORBIDDEN,
        DELETE_TIMED_OUT,
        &serve(dir_e.path(), "terminating.json", TERMINATING_NAMESPACE_LIST),
        "echo configmaps\nexit 0",
        &gets(dir_e.path(), "cat", &[("configmaps", HOLD_CONFIGMAP_LIST)]),
    );
    prepend_path(dir_e.path());
    let err = down(down_opts())
        .await
        .expect_err("a permanent helm failure stays incomplete");
    let (class, _fix) = classify(&err);
    assert_eq!(class, ExitClass::Failure, "{err}");
    assert_eq!(class.code(), 1);
}

#[tokio::test]
async fn cluster_down_extends_for_controller_owned_residue() {
    let _env = RestoredProcessEnv::locked(30, 15_000).await;
    let started = std::time::Instant::now();
    let dir = tempfile::tempdir().expect("tempdir");
    let argv_log = install_qualifying_kubectl(dir.path(), true);
    prepend_path(dir.path());

    down(down_opts())
        .await
        .expect("controller-owned residue that disappears is a completed sweep");
    let logged = fs::read_to_string(&argv_log).expect("read kubectl argv log");
    assert!(
        logged.contains("--timeout=300s"),
        "the initial sweep keeps the 300s argv: {logged}"
    );
    assert!(
        logged.contains("timed out waiting"),
        "the sweep delete must expire before the extension: {logged}"
    );
    assert_eq!(
        labeled_namespace_lists(&logged),
        4,
        "the list becomes empty on the third extension poll: {logged}"
    );
    assert_never_forced(&logged);
    assert!(
        started.elapsed() < std::time::Duration::from_secs(30),
        "the injected deadline must not wait out the production extension: {:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn cluster_down_extension_expiry_stays_transient() {
    let _env = RestoredProcessEnv::locked(40, 2_000).await;
    let started = std::time::Instant::now();
    let dir = tempfile::tempdir().expect("tempdir");
    let argv_log = install_qualifying_kubectl(dir.path(), false);
    prepend_path(dir.path());

    let err = down(down_opts())
        .await
        .expect_err("an extension that never clears the namespace stays incomplete");
    assert_transient(&err);
    let shown = err.to_string();
    assert!(
        shown.contains("waited 600s"),
        "expiry reports the production 600s bound: {shown}"
    );
    assert!(
        shown.contains("agent-ns"),
        "expiry names the namespace: {shown}"
    );
    let logged = fs::read_to_string(&argv_log).expect("read kubectl argv log");
    assert!(
        labeled_namespace_lists(&logged) > 1,
        "expiry must poll before giving up: {logged}"
    );
    assert_never_forced(&logged);
    assert!(
        started.elapsed() < std::time::Duration::from_secs(20),
        "a short injected deadline must not run for the production 300s: {:?}",
        started.elapsed()
    );
}

const QUALIFYING_NAMESPACE_LIST: &str = r#"{"apiVersion":"v1","kind":"List","items":[{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"agent-ns","deletionTimestamp":"2026-01-01T00:00:00Z"},"status":{"phase":"Terminating","conditions":[{"type":"NamespaceDeletionDiscoveryFailure","status":"False"},{"type":"NamespaceDeletionGroupVersionParsingFailure","status":"False"},{"type":"NamespaceDeletionContentFailure","status":"False"},{"type":"NamespaceContentRemaining","status":"False"},{"type":"NamespaceFinalizersRemaining","status":"False"}]}}]}"#;

const EVENT_LIST: &str = r#"{"apiVersion":"v1","kind":"List","items":[{"apiVersion":"v1","kind":"Event","metadata":{"name":"evt-a","namespace":"agent-ns"}}]}"#;

const ENDPOINTS_LIST: &str = r#"{"apiVersion":"v1","kind":"List","items":[{"apiVersion":"v1","kind":"Endpoints","metadata":{"name":"svc-a","namespace":"agent-ns"}}]}"#;

const ENDPOINTSLICE_LIST: &str = r#"{"apiVersion":"v1","kind":"List","items":[{"apiVersion":"discovery.k8s.io/v1","kind":"EndpointSlice","metadata":{"name":"svc-a","namespace":"agent-ns"}}]}"#;

const ROOT_CA_LIST: &str = r#"{"apiVersion":"v1","kind":"List","items":[{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"kube-root-ca.crt","namespace":"agent-ns"}}]}"#;

const MIXED_NAMESPACE_LIST: &str = r#"{"apiVersion":"v1","kind":"List","items":[{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"agent-ns","deletionTimestamp":"2026-01-01T00:00:00Z"},"status":{"phase":"Terminating","conditions":[{"type":"NamespaceDeletionDiscoveryFailure","status":"False"},{"type":"NamespaceDeletionGroupVersionParsingFailure","status":"False"},{"type":"NamespaceDeletionContentFailure","status":"False"},{"type":"NamespaceContentRemaining","status":"False"},{"type":"NamespaceFinalizersRemaining","status":"False"}]}},{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"other-ns","deletionTimestamp":"2026-01-01T00:00:00Z"},"status":{"phase":"Terminating","conditions":[{"type":"NamespaceDeletionDiscoveryFailure","status":"False"},{"type":"NamespaceDeletionGroupVersionParsingFailure","status":"False"},{"type":"NamespaceDeletionContentFailure","status":"False"},{"type":"NamespaceContentRemaining","status":"False"},{"type":"NamespaceFinalizersRemaining","status":"False"}]}}]}"#;

const POD_LIST: &str = r#"{"apiVersion":"v1","kind":"List","items":[{"apiVersion":"v1","kind":"Pod","metadata":{"name":"web","namespace":"other-ns"}}]}"#;

const NAMELESS_EVENT_LIST: &str = r#"{"apiVersion":"v1","kind":"List","items":[{"apiVersion":"v1","kind":"Event","metadata":{"name":"evt-a","namespace":"agent-ns"}},{"apiVersion":"v1","kind":"Event","metadata":{}}]}"#;

const CUSTOM_EVENT_LIST: &str = r#"{"apiVersion":"v1","kind":"List","items":[{"apiVersion":"example.com/v1","kind":"Event","metadata":{"name":"custom-evt","namespace":"agent-ns"}}]}"#;

struct CapturedStderr {
    saved: libc::c_int,
    path: std::path::PathBuf,
}

impl CapturedStderr {
    fn start(path: &Path) -> Self {
        let file = fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(path)
            .expect("open stderr capture");
        let saved = unsafe { libc::dup(libc::STDERR_FILENO) };
        assert!(saved >= 0, "dup stderr");
        let redirected = unsafe { libc::dup2(file.as_raw_fd(), libc::STDERR_FILENO) };
        assert!(redirected >= 0, "redirect stderr");
        Self {
            saved,
            path: path.to_path_buf(),
        }
    }

    fn finish(mut self) -> String {
        let _ = std::io::Write::flush(&mut std::io::stderr());
        self.restore();
        fs::read_to_string(&self.path).unwrap_or_default()
    }

    fn restore(&mut self) {
        if self.saved >= 0 {
            unsafe {
                libc::dup2(self.saved, libc::STDERR_FILENO);
                libc::close(self.saved);
            }
            self.saved = -1;
        }
    }
}

impl Drop for CapturedStderr {
    fn drop(&mut self) {
        self.restore();
    }
}

fn process_absent(pid: u32) -> bool {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        let output = std::process::Command::new("ps")
            .args(["-p", &pid.to_string(), "-o", "pid="])
            .output()
            .expect("inspect stalled child");
        if !output.status.success() {
            return true;
        }
        if std::time::Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}

fn process_gone(pid: u32) -> bool {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        let output = std::process::Command::new("ps")
            .args(["-p", &pid.to_string(), "-o", "stat="])
            .output()
            .expect("inspect stalled child");
        if !output.status.success() {
            return true;
        }
        // A terminal kernel state is stopped; reaping a reparented child
        // belongs to its new parent, which container PID 1 may not do.
        let state = String::from_utf8_lossy(&output.stdout)
            .trim_start()
            .chars()
            .next()
            .unwrap_or('\0');
        if matches!(state, 'Z' | 'X') {
            return true;
        }
        if std::time::Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}

/// Requires confirmed absence of `/proc/<pid>`, not merely an unparsable stat
/// line or a zombie.
#[cfg(target_os = "linux")]
fn process_reaped(pid: u32) -> bool {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        match fs::symlink_metadata(format!("/proc/{pid}")) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return true,
            _ => {}
        }
        if std::time::Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}

fn read_pid(path: &Path) -> u32 {
    fs::read_to_string(path)
        .unwrap_or_default()
        .trim()
        .parse()
        .unwrap_or(0)
}

#[cfg(target_os = "linux")]
#[derive(Debug)]
struct ProcFields {
    state: char,
    pgrp: u32,
}

/// Fields after the comm in `/proc/<pid>/stat`. The comm is wrapped in
/// parentheses and can itself contain parentheses, so the split is the last
/// `)`.
#[cfg(target_os = "linux")]
fn proc_fields(pid: u32) -> Option<ProcFields> {
    let text = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let rest = text.rsplit_once(')')?.1.trim_start();
    let mut fields = rest.split_whitespace();
    let state = fields.next()?.chars().next()?;
    fields.next()?;
    let pgrp = fields.next()?.parse().ok()?;
    Some(ProcFields { state, pgrp })
}

#[cfg(target_os = "linux")]
fn complete_pipe_target(target: &str) -> bool {
    let Some(inode) = target
        .strip_prefix("pipe:[")
        .and_then(|rest| rest.strip_suffix(']'))
    else {
        return false;
    };
    !inode.is_empty() && inode.chars().all(|character| character.is_ascii_digit())
}

/// Validates the fixture holder's recorded identity: its own pid followed by
/// the target of the stdout pipe it inherited from the leader.
#[cfg(target_os = "linux")]
fn recorded_stdout_pipe_for_child(child: u32, record_path: &Path) -> Option<String> {
    let text = fs::read_to_string(record_path).ok()?;
    let mut lines = text.lines();
    let recorded_pid = lines.next()?.trim().parse::<u32>().ok()?;
    let pipe_target = lines.next()?.trim();
    if recorded_pid != child || lines.next().is_some() || !complete_pipe_target(pipe_target) {
        return None;
    }
    Some(pipe_target.to_string())
}

/// The holder owns the stdout pipe the leader started with. When `/proc/<pid>/fd`
/// is readable, the live target must equal the fixture record. Under
/// `NoNewPrivs` the kernel denies that read for child processes, so the
/// fixture-written record tied to this exact child pid is the proof.
#[cfg(target_os = "linux")]
fn holder_owns_original_stdout_pipe(child: u32, record_path: &Path) -> bool {
    let Some(recorded) = recorded_stdout_pipe_for_child(child, record_path) else {
        return false;
    };
    match fs::read_link(format!("/proc/{child}/fd/1")) {
        Ok(target) => target.to_string_lossy() == recorded,
        Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => true,
        Err(_) => false,
    }
}

#[cfg(target_os = "linux")]
fn open_pidfd_io(pid: u32) -> Result<OwnedFd, std::io::Error> {
    let raw = unsafe { libc::syscall(libc::SYS_pidfd_open, pid as libc::pid_t, 0) };
    if raw < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(unsafe { OwnedFd::from_raw_fd(raw as RawFd) })
}

#[cfg(target_os = "linux")]
fn open_pidfd(pid: u32) -> Result<OwnedFd, String> {
    open_pidfd_io(pid).map_err(|error| format!("pidfd_open for pipe holder {pid} failed: {error}"))
}

#[cfg(target_os = "linux")]
fn pidfd_reports_exit(pidfd: &OwnedFd, pid: u32) -> Result<bool, String> {
    let mut pollfd = libc::pollfd {
        fd: pidfd.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    let ready = unsafe { libc::poll(&mut pollfd, 1, 0) };
    if ready < 0 {
        let error = std::io::Error::last_os_error();
        if error.kind() == std::io::ErrorKind::Interrupted {
            return Ok(false);
        }
        return Err(format!(
            "polling pidfd for pipe holder {pid} failed: {error}"
        ));
    }
    if ready == 0 {
        return Ok(false);
    }
    if pollfd.revents & (libc::POLLERR | libc::POLLNVAL) != 0 {
        return Err(format!(
            "pidfd for pipe holder {pid} reported poll error events {:?}",
            pollfd.revents
        ));
    }
    if pollfd.revents & (libc::POLLIN | libc::POLLHUP) != 0 {
        return Ok(true);
    }
    Err(format!(
        "pidfd for pipe holder {pid} reported unexpected events {:?}",
        pollfd.revents
    ))
}

/// Waits for the pidfd of the original pipe holder to report exit before the
/// absolute deadline. Readiness after the deadline and poll errors are failures.
#[cfg(target_os = "linux")]
fn wait_for_pidfd_exit_with_deadline(
    pidfd: &OwnedFd,
    pid: u32,
    deadline: std::time::Instant,
) -> Result<(), String> {
    loop {
        let now = std::time::Instant::now();
        if now >= deadline {
            return Err(format!(
                "pidfd for pipe holder {pid} did not report exit before the six-second deadline"
            ));
        }
        let remaining = deadline - now;
        let timeout_ms = remaining.as_micros().div_ceil(1000).min(i32::MAX as u128) as i32;
        let mut pollfd = libc::pollfd {
            fd: pidfd.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        let ready = unsafe { libc::poll(&mut pollfd, 1, timeout_ms) };
        if ready < 0 {
            let error = std::io::Error::last_os_error();
            if error.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return Err(format!(
                "polling pidfd for pipe holder {pid} failed: {error}"
            ));
        }
        if ready == 0 {
            return Err(format!(
                "pidfd for pipe holder {pid} did not report exit before the six-second deadline"
            ));
        }
        if std::time::Instant::now() > deadline {
            return Err(format!(
                "pidfd for pipe holder {pid} reported exit after the six-second deadline"
            ));
        }
        if pollfd.revents & (libc::POLLERR | libc::POLLNVAL) != 0 {
            return Err(format!(
                "pidfd for pipe holder {pid} reported poll error events {:?}",
                pollfd.revents
            ));
        }
        if pollfd.revents & (libc::POLLIN | libc::POLLHUP) != 0 {
            return Ok(());
        }
        return Err(format!(
            "pidfd for pipe holder {pid} reported unexpected events {:?}",
            pollfd.revents
        ));
    }
}

#[cfg(target_os = "linux")]
fn qualifying_pipe_holder(
    parent_path: &Path,
    child_path: &Path,
    pipe_record: &Path,
) -> Result<(u32, u32), String> {
    let parent = read_pid(parent_path);
    let child = read_pid(child_path);
    if parent <= 1 || child <= 1 || parent == child {
        return Err(format!("no sample parent={parent} child={child}"));
    }
    let leader = proc_fields(parent);
    let holder = proc_fields(child);
    let last = format!("parent={parent} child={child} leader={leader:?} holder={holder:?}");
    match (&leader, &holder) {
        (Some(leader), Some(holder))
            if leader.state == 'Z'
                && holder.state != 'Z'
                && holder.pgrp == parent
                && leader.pgrp == parent
                && holder_owns_original_stdout_pipe(child, pipe_record) =>
        {
            Ok((parent, child))
        }
        _ => Err(last),
    }
}

/// The leader has exited. Its children are reparented at exit, so the pipe
/// holder is no longer a child of that zombie. The proof is that the leader
/// stays unreaped while the live holder keeps the stdout pipe and the group.
/// `wait_with_output` reaps the leader as soon as it exits, so this window
/// does not last. A descendant that is only an orphan zombie is not accepted.
/// The pidfd is acquired when the qualifying window starts, revalidated right
/// after opening, and retained through the 400 ms observation and for teardown
/// so the handle names the exact original holder.
#[cfg(target_os = "linux")]
fn leader_stayed_unreaped_while_child_held_the_pipe(
    parent_path: &Path,
    child_path: &Path,
    pipe_record: &Path,
    holder_pidfd: &Mutex<Option<OwnedFd>>,
) -> Result<(), String> {
    let started = std::time::Instant::now();
    let mut held_since: Option<std::time::Instant> = None;
    let mut last = String::from("no sample");
    while started.elapsed() < std::time::Duration::from_secs(5) {
        match qualifying_pipe_holder(parent_path, child_path, pipe_record) {
            Ok((_, child)) => {
                let exited = {
                    let guard = holder_pidfd
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    match guard.as_ref() {
                        Some(pidfd) => Some(pidfd_reports_exit(pidfd, child)?),
                        None => None,
                    }
                };
                match exited {
                    Some(true) => {
                        *holder_pidfd
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
                        held_since = None;
                    }
                    Some(false) => {
                        let since = held_since.get_or_insert_with(std::time::Instant::now);
                        if since.elapsed() >= std::time::Duration::from_millis(400) {
                            let still_qualifying =
                                qualifying_pipe_holder(parent_path, child_path, pipe_record)
                                    .is_ok();
                            let exited = {
                                let guard = holder_pidfd
                                    .lock()
                                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                                match guard.as_ref() {
                                    Some(pidfd) => Some(pidfd_reports_exit(pidfd, child)?),
                                    None => None,
                                }
                            };
                            if still_qualifying && exited == Some(false) {
                                return Ok(());
                            }
                            if exited == Some(true) {
                                *holder_pidfd
                                    .lock()
                                    .unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
                            }
                            held_since = None;
                        }
                    }
                    None => {
                        let pidfd = open_pidfd(child)?;
                        let still_qualifying =
                            qualifying_pipe_holder(parent_path, child_path, pipe_record).is_ok();
                        if still_qualifying && !pidfd_reports_exit(&pidfd, child)? {
                            *holder_pidfd
                                .lock()
                                .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(pidfd);
                            held_since = Some(std::time::Instant::now());
                        }
                    }
                }
            }
            Err(sample) => {
                last = sample;
                held_since = None;
                // Keep any verified holder handle for teardown even if this
                // observation failed after acquiring it.
            }
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    Err(format!(
        "the exited leader did not stay unreaped while the descendant held the pipe: {last}"
    ))
}

/// Stops a live pipe holder in the fixture's group after a failed assertion.
/// Only the verified pidfd retained by the watcher is used; a numeric pid is
/// never signaled, so pid and process-group reuse cannot hit another process.
#[cfg(target_os = "linux")]
fn stop_leaked_sleep(child_path: &Path, pidfd: Option<&OwnedFd>) -> bool {
    let child = read_pid(child_path);
    if child <= 1 {
        return pidfd.is_none();
    }
    let Some(holder_pidfd) = pidfd else {
        eprintln!("cleanup has no verified pidfd for pipe holder {child}");
        return false;
    };
    match pidfd_reports_exit(holder_pidfd, child) {
        Ok(true) => return true,
        Ok(false) => {}
        Err(error) => {
            eprintln!("cleanup could not poll pidfd for pipe holder {child}: {error}");
            return false;
        }
    }
    let sent = unsafe {
        libc::syscall(
            libc::SYS_pidfd_send_signal,
            holder_pidfd.as_raw_fd(),
            libc::SIGKILL,
            std::ptr::null::<libc::siginfo_t>(),
            0,
        )
    };
    if sent < 0 {
        let error = std::io::Error::last_os_error();
        if error.raw_os_error() != Some(libc::ESRCH) {
            eprintln!("cleanup could not signal pipe holder {child}: {error}");
            return false;
        }
    }
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    match wait_for_pidfd_exit_with_deadline(holder_pidfd, child, deadline) {
        Ok(()) => true,
        Err(error) => {
            eprintln!("cleanup could not confirm pipe holder {child} exited: {error}");
            false
        }
    }
}

#[cfg(target_os = "linux")]
fn proc_is_stopped_in_group(fields: Option<&ProcFields>, expected_pgrp: u32) -> bool {
    fields.is_none_or(|fields| matches!(fields.state, 'Z' | 'X') || fields.pgrp != expected_pgrp)
}

/// Waits for a reparented member of `expected_pgrp` to reach a terminal kernel
/// state (`Z`, `X`, or gone from `expected_pgrp`).
///
/// On Linux, `do_exit()` closes open file descriptors (`exit_files()`) before
/// `exit_notify()` sets `EXIT_ZOMBIE` or `EXIT_DEAD`. Pipe EOF therefore wakes
/// `run_post_timeout_read` while the `SIGKILL`ed descendant can still read as
/// `R` or `D` in `/proc/<pid>/stat` until it finishes exiting.
#[cfg(target_os = "linux")]
fn wait_for_process_stopped_in_group_with<F>(
    pid: u32,
    expected_pgrp: u32,
    timeout: std::time::Duration,
    poll_interval: std::time::Duration,
    mut read_fields: F,
) -> Result<(), String>
where
    F: FnMut(u32) -> Option<ProcFields>,
{
    let deadline = std::time::Instant::now() + timeout;
    loop {
        let fields = read_fields(pid);
        if proc_is_stopped_in_group(fields.as_ref(), expected_pgrp) {
            return Ok(());
        }
        if std::time::Instant::now() >= deadline {
            return Err(format!(
                "pipe holder {pid} is still running in group {expected_pgrp}: {fields:?}"
            ));
        }
        std::thread::sleep(poll_interval);
    }
}

#[tokio::test]
async fn cluster_down_extension_refuses_a_mixed_namespace() {
    let _env = RestoredProcessEnv::locked(30, 800).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let pod_handler = format!(
        "if [ \"$1\" = get ] && [ \"$2\" = pods ]; then\n  if [ \"$ns\" = other-ns ]; then\n    cat '{}'\n  else\n    printf '%s\\n' '{EMPTY_LIST}'\n  fi\n  exit 0\nfi\n",
        put(dir.path(), "pod.json", POD_LIST)
    );
    let argv_log = install_stubs(
        dir.path(),
        true,
        HELM_OK,
        DELETE_TIMED_OUT,
        &serve(dir.path(), "mixed.json", MIXED_NAMESPACE_LIST),
        "printf '%s\\n' events endpoints endpointslices configmaps pods\nexit 0",
        &(gets(dir.path(), SED_NAMESPACE, &STANDARD_RESOURCES) + &pod_handler),
    );
    prepend_path(dir.path());

    let err = down(down_opts())
        .await
        .expect_err("one non-qualifying namespace refuses the extension");
    assert_transient(&err);
    let shown = err.to_string();
    assert!(shown.contains("waited 300s"), "{shown}");
    assert!(!shown.contains("waited 600s"), "{shown}");
    assert!(shown.contains("agent-ns"), "{shown}");
    assert!(shown.contains("other-ns"), "{shown}");
    assert!(shown.contains("web"), "{shown}");
    let logged = fs::read_to_string(&argv_log).expect("read kubectl argv log");
    assert_eq!(labeled_namespace_lists(&logged), 1, "{logged}");
    assert_eq!(api_resource_calls(&logged), 1, "{logged}");
    assert_never_forced(&logged);
}

#[tokio::test]
async fn cluster_down_extension_refuses_incomplete_inventory() {
    let env = RestoredProcessEnv::locked(30, 800).await;

    let dir = tempfile::tempdir().expect("tempdir");
    let nameless = [
        ("events", NAMELESS_EVENT_LIST),
        STANDARD_RESOURCES[1],
        STANDARD_RESOURCES[2],
        STANDARD_RESOURCES[3],
    ];
    let argv_log = install_stubs(
        dir.path(),
        true,
        HELM_OK,
        DELETE_TIMED_OUT,
        &serve(dir.path(), "qualifying.json", QUALIFYING_NAMESPACE_LIST),
        STANDARD_API,
        &gets(dir.path(), "cat", &nameless),
    );
    prepend_path(dir.path());
    let err = down(down_opts())
        .await
        .expect_err("an object without a name cannot qualify");
    assert_transient(&err);
    let shown = err.to_string();
    assert!(shown.contains("waited 300s"), "{shown}");
    assert!(!shown.contains("waited 600s"), "{shown}");
    let logged = fs::read_to_string(&argv_log).expect("read kubectl argv log");
    assert_eq!(labeled_namespace_lists(&logged), 1, "{logged}");
    assert_never_forced(&logged);

    env.restore_now();
    let dir = tempfile::tempdir().expect("tempdir");
    let custom = [
        &STANDARD_RESOURCES[..],
        &[("widgets.example.com", CUSTOM_EVENT_LIST)],
    ]
    .concat();
    let argv_log = install_stubs(
        dir.path(),
        true,
        HELM_OK,
        DELETE_TIMED_OUT,
        &serve(dir.path(), "qualifying.json", QUALIFYING_NAMESPACE_LIST),
        "printf '%s\\n' events endpoints endpointslices configmaps widgets.example.com\nexit 0",
        &gets(dir.path(), "cat", &custom),
    );
    prepend_path(dir.path());
    let err = down(down_opts())
        .await
        .expect_err("a custom resource group cannot qualify");
    assert_transient(&err);
    let shown = err.to_string();
    assert!(shown.contains("waited 300s"), "{shown}");
    assert!(!shown.contains("waited 600s"), "{shown}");
    assert!(shown.contains("custom-evt"), "{shown}");
    let logged = fs::read_to_string(&argv_log).expect("read kubectl argv log");
    assert_eq!(labeled_namespace_lists(&logged), 1, "{logged}");
    assert_eq!(api_resource_calls(&logged), 1, "{logged}");

    env.restore_now();
    let dir = tempfile::tempdir().expect("tempdir");
    install_stubs(
        dir.path(),
        false,
        HELM_OK,
        DELETE_TIMED_OUT,
        ":",
        ":",
        &any_namespace("printf '%s\\n' '{'\nexit 0"),
    );
    prepend_path(dir.path());
    let err = down(down_opts())
        .await
        .expect_err("a malformed namespace list is not an empty sweep");
    assert_transient(&err);
    let shown = err.to_string();
    assert!(shown.contains("waited 300s"), "{shown}");
    assert!(!shown.contains("waited 600s"), "{shown}");
}

#[tokio::test]
async fn cluster_down_extension_does_not_repeat_discovery() {
    let _env = RestoredProcessEnv::locked(30, 15_000).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let argv_log = install_qualifying_kubectl(dir.path(), true);
    prepend_path(dir.path());

    down(down_opts())
        .await
        .expect("controller-owned residue that disappears is a completed sweep");
    let logged = fs::read_to_string(&argv_log).expect("read kubectl argv log");
    assert_eq!(
        api_resource_calls(&logged),
        1,
        "discovery runs once, at admission: {logged}"
    );
    assert_eq!(resource_gets(&logged, "events"), 1, "{logged}");
    assert_eq!(resource_gets(&logged, "endpoints"), 1, "{logged}");
    assert_eq!(resource_gets(&logged, "endpointslices"), 1, "{logged}");
    assert_eq!(resource_gets(&logged, "configmaps"), 1, "{logged}");
    assert_eq!(labeled_namespace_lists(&logged), 4, "{logged}");
}

#[tokio::test]
async fn cluster_down_extension_kills_a_stalled_child() {
    let _env = RestoredProcessEnv::locked(40, 800).await;
    let started = std::time::Instant::now();
    let dir = tempfile::tempdir().expect("tempdir");
    let parent_pid = dir.path().join("parent.pid");
    let child_pid = dir.path().join("child.pid");
    let argv_log = install_stubs(
        dir.path(),
        true,
        HELM_OK,
        DELETE_TIMED_OUT,
        &serve(dir.path(), "qualifying.json", QUALIFYING_NAMESPACE_LIST),
        &format!(
            "echo $$ > '{}'\n(sleep 8) &\necho $! > '{}'\nsleep 8\nexit 0",
            parent_pid.display(),
            child_pid.display()
        ),
        "",
    );
    prepend_path(dir.path());

    let err = down(down_opts())
        .await
        .expect_err("a stalled discovery read stays inside the post-timeout deadline");
    let elapsed = started.elapsed();
    assert!(
        elapsed < std::time::Duration::from_secs(4),
        "the stalled child must be reaped inside the deadline, elapsed {elapsed:?}"
    );
    assert_transient(&err);
    let shown = err.to_string();
    assert!(shown.contains("waited 300s"), "{shown}");
    assert!(!shown.contains("waited 600s"), "{shown}");
    assert!(shown.contains("agent-ns"), "{shown}");
    let parent = read_pid(&parent_pid);
    let child = read_pid(&child_pid);
    assert!(parent > 0, "the stalled kubectl must record its pid");
    assert!(child > 0, "the stalled kubectl must record its grandchild");
    assert!(
        process_absent(parent),
        "stalled kubectl {parent} is still running"
    );
    assert!(
        process_gone(child),
        "stalled grandchild {child} is still running"
    );
    let logged = fs::read_to_string(&argv_log).expect("read kubectl argv log");
    assert!(logged.contains("--timeout=300s"), "{logged}");
    assert_eq!(labeled_namespace_lists(&logged), 1, "{logged}");
    assert_never_forced(&logged);
}

#[tokio::test]
async fn cluster_down_extension_reports_removed() {
    let _env = RestoredProcessEnv::locked(30, 15_000).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let argv_log = install_qualifying_kubectl(dir.path(), true);
    let stderr_path = dir.path().join("stderr.txt");
    prepend_path(dir.path());
    let captured = CapturedStderr::start(&stderr_path);

    let output = down(down_opts())
        .await
        .expect("controller-owned residue that disappears is a completed sweep");
    let shown = captured.finish();
    assert!(
        matches!(
            output,
            ClusterDownOutput::Down {
                release_was_absent: false
            }
        ),
        "the normal down entry must finish as a removed release"
    );
    let sweep = shown
        .lines()
        .find(|line| line.contains("sweeping namespaces"))
        .unwrap_or("");
    assert!(
        sweep.contains("removed") && !sweep.contains("no matching"),
        "the sweep line must say Removed and must not say NoMatch: {sweep}\n{shown}"
    );
    let logged = fs::read_to_string(&argv_log).expect("read kubectl argv log");
    assert!(
        logged.contains("timed out waiting"),
        "the removed result follows the timed-out delete: {logged}"
    );
}

#[tokio::test]
async fn cluster_down_extension_failed_list_keeps_the_last_namespaces() {
    let _env = RestoredProcessEnv::locked(40, 1_200).await;
    let started = std::time::Instant::now();
    let dir = tempfile::tempdir().expect("tempdir");
    let qualifying = serve(dir.path(), "qualifying.json", QUALIFYING_NAMESPACE_LIST);
    let argv_log = install_stubs(
        dir.path(),
        true,
        HELM_OK,
        DELETE_TIMED_OUT,
        &counted(
            dir.path(),
            &format!("if [ \"$n\" -ge 1 ]; then\n  {REJECT_LIST}\nfi\n{qualifying}"),
        ),
        STANDARD_API,
        &gets(dir.path(), "cat", &STANDARD_RESOURCES),
    );
    prepend_path(dir.path());

    let err = down(down_opts())
        .await
        .expect_err("a failed namespace list is not an empty sweep");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(8),
        "a failed poll must stay inside the injected deadline: {:?}",
        started.elapsed()
    );
    assert_transient(&err);
    let shown = err.to_string();
    assert!(shown.contains("waited 600s"), "{shown}");
    assert!(shown.contains("agent-ns"), "{shown}");
    assert!(
        shown.contains("evt-a"),
        "expiry keeps the last admitted objects: {shown}"
    );
    let logged = fs::read_to_string(&argv_log).expect("read kubectl argv log");
    assert_eq!(api_resource_calls(&logged), 1, "{logged}");
    assert!(labeled_namespace_lists(&logged) > 1, "{logged}");
    assert_never_forced(&logged);
}

/// The leader exits while a descendant still holds the output pipe and stays
/// in the leader's process group. `$$` inside the holder is the holder's own
/// pid because it comes from the `sh -c` invocation that `exec sleep` keeps.
/// The read has to leave the leader unreaped while that child holds the pipe,
/// then stop the child itself. Reaping the leader the way `wait_with_output`
/// does fails the unreaped observation even when a later signal happens to
/// reach the group.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn cluster_down_extension_stops_a_pipe_holder_after_the_leader_exits() {
    let _env = RestoredProcessEnv::locked(40, 3_000).await;
    let started = std::time::Instant::now();
    let deadline = started + std::time::Duration::from_secs(6);
    let dir = tempfile::tempdir().expect("tempdir");
    let parent_pid = dir.path().join("parent.pid");
    let child_pid = dir.path().join("child.pid");
    let parent_pgid = dir.path().join("parent.pgid");
    let child_pgid = dir.path().join("child.pgid");
    let child_ready = dir.path().join("child.ready");
    let child_pipe = dir.path().join("child.pipe");
    let argv_log = install_stubs(
        dir.path(),
        true,
        HELM_OK,
        DELETE_TIMED_OUT,
        &serve(dir.path(), "qualifying.json", QUALIFYING_NAMESPACE_LIST),
        &format!(
            r#"echo $$ > '{parent_pid}'
  sed -n 's/.*) [^ ]* [^ ]* \([0-9][0-9]*\).*/\1/p' /proc/$$/stat > '{parent_pgid}'
  sh -c '
    exec 3>&1
    trap "" HUP TERM
    printf "%s\n" "$$" > "$1"
    readlink /proc/self/fd/3 >> "$1"
    exec 3>&-
    # fd 1 remains the original stdout pipe across exec sleep.
    echo ready > "$2"
    exec sleep 30
  ' holder '{child_pipe}' '{child_ready}' &
  echo $! > '{child_pid}'
  while [ ! -s '{child_ready}' ]; do
    :
  done
  sed -n 's/.*) [^ ]* [^ ]* \([0-9][0-9]*\).*/\1/p' "/proc/$(cat '{child_pid}')/stat" > '{child_pgid}'
  exit 0"#,
            parent_pid = parent_pid.display(),
            child_pid = child_pid.display(),
            parent_pgid = parent_pgid.display(),
            child_pgid = child_pgid.display(),
            child_ready = child_ready.display(),
            child_pipe = child_pipe.display(),
        ),
        "",
    );
    prepend_path(dir.path());
    let parent_watch = parent_pid.clone();
    let child_watch = child_pid.clone();
    let pipe_watch = child_pipe.clone();
    let holder_pidfd: Arc<Mutex<Option<OwnedFd>>> = Arc::new(Mutex::new(None));
    let holder_pidfd_watch = Arc::clone(&holder_pidfd);
    let watcher = std::thread::spawn(move || {
        leader_stayed_unreaped_while_child_held_the_pipe(
            &parent_watch,
            &child_watch,
            &pipe_watch,
            &holder_pidfd_watch,
        )
    });
    // Runs on the way out, including after a failed assertion. It does not
    // run before the process checks, so it cannot hide a descendant the sweep
    // left behind.
    struct StopLeakedSleep<'a> {
        child: &'a Path,
        holder_pidfd: Arc<Mutex<Option<OwnedFd>>>,
    }
    impl Drop for StopLeakedSleep<'_> {
        fn drop(&mut self) {
            let slot = self
                .holder_pidfd
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let stopped = stop_leaked_sleep(self.child, slot.as_ref());
            if !stopped {
                if std::thread::panicking() {
                    eprintln!("failed to confirm leaked pipe holder exited during teardown");
                } else {
                    panic!("failed to confirm leaked pipe holder exited during teardown");
                }
            }
        }
    }
    let _stop_leaked_sleep_guard = StopLeakedSleep {
        child: &child_pid,
        holder_pidfd: Arc::clone(&holder_pidfd),
    };

    let err = down(down_opts())
        .await
        .expect_err("a pipe held by a descendant must not outlive the deadline");
    let elapsed = started.elapsed();
    watcher
        .join()
        .expect("pipe-holder watcher")
        .expect("the exited leader must stay unreaped while the descendant holds the pipe");
    assert!(
        elapsed < std::time::Duration::from_secs(6),
        "the pipe holder must be stopped inside the deadline, not by its own 30s sleep: {elapsed:?}"
    );
    assert_transient(&err);
    let shown = err.to_string();
    assert!(shown.contains("waited 300s"), "{shown}");
    assert!(!shown.contains("waited 600s"), "{shown}");
    let parent = read_pid(&parent_pid);
    let child = read_pid(&child_pid);
    let parent_group = read_pid(&parent_pgid);
    let child_group = read_pid(&child_pgid);
    assert!(parent > 1, "the leader must record its pid");
    assert!(child > 1, "the pipe holder must record the background pid");
    assert_ne!(
        child, parent,
        "the pipe holder must not be the leader pid repeated by $$"
    );
    assert_eq!(
        parent_group, parent,
        "the leader must be the process group id"
    );
    assert_eq!(
        child_group, parent,
        "the pipe holder must stay in the leader's group so a group signal can stop it"
    );
    {
        let slot = holder_pidfd
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let holder_pidfd = slot
            .as_ref()
            .expect("pidfd held for the original pipe holder");
        wait_for_pidfd_exit_with_deadline(holder_pidfd, child, deadline)
            .expect("pipe holder must stop after the leader exited");
    }
    assert!(
        process_reaped(parent),
        "leader {parent} was not reaped after the group was stopped"
    );
    let logged = fs::read_to_string(&argv_log).expect("read kubectl argv log");
    assert_eq!(labeled_namespace_lists(&logged), 1, "{logged}");
    assert_never_forced(&logged);
}

#[cfg(target_os = "linux")]
#[test]
fn pipe_holder_stop_wait_handles_do_exit_transition_and_rejects_live_holder() {
    let mut samples = [
        Some(ProcFields {
            state: 'R',
            pgrp: 4200,
        }),
        Some(ProcFields {
            state: 'Z',
            pgrp: 4200,
        }),
    ]
    .into_iter();
    let res = wait_for_process_stopped_in_group_with(
        4201,
        4200,
        std::time::Duration::from_millis(200),
        std::time::Duration::from_millis(1),
        |_| samples.next().unwrap_or(None),
    );
    assert!(
        res.is_ok(),
        "a process finishing do_exit() from R to Z must be accepted: {res:?}"
    );

    let dead = wait_for_process_stopped_in_group_with(
        4201,
        4200,
        std::time::Duration::ZERO,
        std::time::Duration::from_millis(1),
        |_| {
            Some(ProcFields {
                state: 'X',
                pgrp: 4200,
            })
        },
    );
    assert!(dead.is_ok(), "EXIT_DEAD (X) must be accepted: {dead:?}");

    let recycled = wait_for_process_stopped_in_group_with(
        4201,
        4200,
        std::time::Duration::ZERO,
        std::time::Duration::from_millis(1),
        |_| {
            Some(ProcFields {
                state: 'S',
                pgrp: 9999,
            })
        },
    );
    assert!(
        recycled.is_ok(),
        "a pid recycled into a different process group must be accepted: {recycled:?}"
    );

    let still_live = wait_for_process_stopped_in_group_with(
        4201,
        4200,
        std::time::Duration::from_millis(25),
        std::time::Duration::from_millis(5),
        |_| {
            Some(ProcFields {
                state: 'S',
                pgrp: 4200,
            })
        },
    );
    let err = still_live.expect_err("a live holder in the leader's group must fail");
    assert!(err.contains("4201"), "{err}");
    assert!(err.contains("4200"), "{err}");
}

#[tokio::test]
async fn cluster_down_extension_expiry_names_the_updated_namespace_set() {
    let _env = RestoredProcessEnv::locked(40, 2_000).await;
    let started = std::time::Instant::now();
    let dir = tempfile::tempdir().expect("tempdir");
    let qualifying = serve(dir.path(), "qualifying.json", QUALIFYING_NAMESPACE_LIST);
    let renamed = serve(
        dir.path(),
        "renamed.json",
        r#"{"apiVersion":"v1","kind":"List","items":[{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"renamed-ns"}}]}"#,
    );
    let argv_log = install_stubs(
        dir.path(),
        true,
        HELM_OK,
        DELETE_TIMED_OUT,
        &counted(
            dir.path(),
            &format!(
                "if [ \"$n\" -ge 2 ]; then\n  {REJECT_LIST}\nfi\nif [ \"$n\" -eq 1 ]; then\n  {renamed}\nfi\n{qualifying}"
            ),
        ),
        STANDARD_API,
        &gets(dir.path(), "cat", &STANDARD_RESOURCES),
    );
    prepend_path(dir.path());

    let err = down(down_opts())
        .await
        .expect_err("a changed namespace set that then fails to read still expires");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(8),
        "expiry must stay inside the injected deadline: {:?}",
        started.elapsed()
    );
    assert_transient(&err);
    let shown = err.to_string();
    assert!(shown.contains("waited 600s"), "{shown}");
    assert!(
        shown.contains("namespace renamed-ns"),
        "expiry must name the namespace set from the successful poll: {shown}"
    );
    assert!(
        !shown.contains("namespace agent-ns"),
        "a failed read must not restore the admission set: {shown}"
    );
    let logged = fs::read_to_string(&argv_log).expect("read kubectl argv log");
    assert!(
        labeled_namespace_lists(&logged) > 2,
        "the successful poll and a later failed read must both happen: {logged}"
    );
    assert_eq!(api_resource_calls(&logged), 1, "{logged}");
    assert_never_forced(&logged);
}
