//! Apply the connector objects the API rendered, and prune what is no longer
//! declared (ADR-0086, #1063).
//!
//! The API computes these manifests; this applies them. That split is
//! deliberate: rendering is a pure function, so the API needs no cluster access
//! and keeps its deliberately read-only RBAC even though it is the service that
//! receives internet webhooks. Applying happens here, under the operator's own
//! kubectl credentials -- where cluster-write authority already lived.
//!
//! Pruning is the reason this is not a bare `kubectl apply`. Every object
//! carries a label naming the agent that declared it, so removing a connector
//! from `connectors.yaml` removes its Deployment, Service, and NetworkPolicies
//! on the next deploy. Without that, a deleted connector leaves a pod running
//! with a credential mounted and nothing referencing it -- the kind of leak
//! nobody notices because nothing breaks. Connector objects are written by
//! server-side apply (see [`connector_apply_args`]).
//!
//! Apply success is not connector health (#2350). After apply+prune, each
//! hosted Deployment is waited on until Ready or a terminal pod reason, bounded
//! by [`CONNECTOR_ROLLOUT_DEADLINE`]. A CreateContainerConfigError whose message
//! is the kubelet secret or configmap cache sync timeout stays in progress until
//! that same deadline. An empty status message stays in progress only when every
//! failure event is that timeout. A failed wait is nonzero and does not roll the
//! agent or version back.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use regex::Regex;
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::secrets::{
    keys_being_replaced, replacement_warning_line, write_intent_line, SecretScope,
};

/// Marks every object this command owns, so pruning can find them again.
pub const OWNER_LABEL: &str = "curie.dev/connector-owner";

/// The label value for an agent's connector objects.
pub fn owner_value(agent_name: &str) -> String {
    agent_name.to_string()
}

/// Pod-template annotation that rolls a connector when its consumed Secret keys change.
pub const CONNECTOR_SECRET_DIGEST: &str = "curie.dev/connector-secret-digest";

/// Stamp each Deployment with a digest of the owned Secret keys it consumes.
///
/// A Deployment that references none of those keys is left unchanged, including
/// its existing annotations. The digest is a rollout fingerprint only.
pub fn stamp_secret_digests(
    manifests: &mut [Value],
    owned_secret_name: &str,
    values: &BTreeMap<String, String>,
) {
    for manifest in manifests {
        if manifest.get("kind").and_then(Value::as_str) != Some("Deployment") {
            continue;
        }
        let Some(keys) = consumed_owned_keys(manifest, owned_secret_name, values) else {
            continue;
        };
        if keys.is_empty() {
            continue;
        }
        let digest = secret_digest(&keys, values);
        let annotations = manifest
            .pointer_mut("/spec/template/metadata")
            .and_then(Value::as_object_mut);
        let Some(metadata) = annotations else {
            continue;
        };
        let map = metadata
            .entry("annotations")
            .or_insert_with(|| Value::Object(Default::default()));
        if let Some(map) = map.as_object_mut() {
            map.insert(CONNECTOR_SECRET_DIGEST.to_string(), Value::String(digest));
        }
    }
}

fn consumed_owned_keys(
    deployment: &Value,
    owned_secret_name: &str,
    values: &BTreeMap<String, String>,
) -> Option<BTreeSet<String>> {
    let spec = deployment.pointer("/spec/template/spec")?;
    let mut keys = BTreeSet::new();
    for container_field in ["containers", "initContainers"] {
        let Some(containers) = spec.get(container_field).and_then(Value::as_array) else {
            continue;
        };
        for container in containers {
            let Some(env) = container.get("env").and_then(Value::as_array) else {
                continue;
            };
            for entry in env {
                let Some(reference) = entry.pointer("/valueFrom/secretKeyRef") else {
                    continue;
                };
                if reference.get("name").and_then(Value::as_str) != Some(owned_secret_name) {
                    continue;
                }
                let Some(key) = reference.get("key").and_then(Value::as_str) else {
                    continue;
                };
                if values.contains_key(key) {
                    keys.insert(key.to_string());
                }
            }
        }
    }
    if let Some(volumes) = spec.get("volumes").and_then(Value::as_array) {
        for volume in volumes {
            let Some(secret) = volume.get("secret") else {
                continue;
            };
            if secret.get("secretName").and_then(Value::as_str) != Some(owned_secret_name) {
                continue;
            }
            let Some(items) = secret.get("items").and_then(Value::as_array) else {
                continue;
            };
            for item in items {
                let Some(key) = item.get("key").and_then(Value::as_str) else {
                    continue;
                };
                if values.contains_key(key) {
                    keys.insert(key.to_string());
                }
            }
        }
    }
    Some(keys)
}

fn secret_digest(keys: &BTreeSet<String>, values: &BTreeMap<String, String>) -> String {
    let consumed: BTreeMap<&str, &str> = keys
        .iter()
        .filter_map(|key| values.get(key).map(|value| (key.as_str(), value.as_str())))
        .collect();
    let encoded = serde_json::to_vec(&consumed).unwrap_or_default();
    hex_sha256(&encoded)
}

fn hex_sha256(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Stamp the owner label onto each rendered object.
///
/// Applied here rather than in the renderer because ownership is a property of
/// *this deploy*, not of the declaration -- the same bundle deployed as two
/// agents must not have one prune the other's objects.
pub fn label_objects(manifests: &[Value], agent_name: &str) -> Vec<Value> {
    manifests
        .iter()
        .cloned()
        .map(|mut obj| {
            if let Some(meta) = obj.get_mut("metadata").and_then(|m| m.as_object_mut()) {
                let labels = meta
                    .entry("labels")
                    .or_insert_with(|| Value::Object(Default::default()));
                if let Some(map) = labels.as_object_mut() {
                    map.insert(
                        OWNER_LABEL.to_string(),
                        Value::String(owner_value(agent_name)),
                    );
                }
            }
            obj
        })
        .collect()
}

/// Field manager the CLI uses when it server-side applies connector objects.
///
/// A stable name, distinct from the reconciler's `curie-connector-reconciler`,
/// because a shared manager would let each writer's apply remove fields only the
/// other declares (for example the CLI's `curie.dev/connector-secret-digest` pod
/// template annotation). Changing the name orphans ownership on every live
/// object.
pub const CONNECTOR_FIELD_MANAGER: &str = "curie-cli-connectors";

/// Client-side `kubectl apply` argv for a JSON document supplied on stdin.
///
/// Kept for the owning-agent sandbox pool clone, which is not a connector object
/// and has no concurrent writer. Connector objects use [`connector_apply_args`].
///
/// kubectl accepts JSON wherever it accepts YAML, so the manifests travel from
/// the API as JSON and never need a YAML serializer on this side.
pub fn apply_args(namespace: &str) -> Vec<String> {
    vec![
        "kubectl".into(),
        "-n".into(),
        namespace.into(),
        "apply".into(),
        "-f".into(),
        "-".into(),
    ]
}

/// Server-side `kubectl apply` argv for the connector document on stdin.
///
/// Server-side apply makes create-or-update one API server operation, so the
/// in-cluster reconciler creating the same object concurrently becomes an
/// update instead of AlreadyExists (#5131). `--force-conflicts` is the same
/// drift policy ADR 0090 gives the reconciler and applies only to the declared
/// connector objects and the owned Secret; undeclared fields and unlabelled
/// objects are untouched. It also never writes a `last-applied-configuration`
/// copy of the Secret's stringData.
///
/// The flags follow `-f -` deliberately.
pub fn connector_apply_args(namespace: &str) -> Vec<String> {
    let mut args = apply_args(namespace);
    args.extend([
        "--server-side".into(),
        "--force-conflicts".into(),
        format!("--field-manager={CONNECTOR_FIELD_MANAGER}"),
    ]);
    args
}

/// Shared with `comms` rollout status: other kubectl rollouts wait 120s.
/// Connector deploy uses that bound once for every connector Deployment.
pub const CONNECTOR_ROLLOUT_DEADLINE: Duration = Duration::from_secs(120);

/// Last-log excerpt is a diagnostic, not a dump. kubectl `--tail` matches this.
pub const LAST_LOG_TAIL_LINES: usize = 20;

/// Last-log excerpt character cap after redaction.
pub const LAST_LOG_MAX_CHARS: usize = 2048;

/// A hosted connector Deployment that `cluster deploy` must see become Ready.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConnectorWorkload {
    pub connector: String,
    pub deployment: String,
}

/// Observed rollout state. Kubernetes `message` fields never enter this value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RolloutObservation {
    Ready,
    Pending,
    Failed {
        reason: &'static str,
        pod: Option<String>,
    },
}

/// `kubectl rollout status` argv. Kept so the wait bound stays the comms 120s.
pub fn rollout_status_args(namespace: &str, deployment: &str, timeout: Duration) -> Vec<String> {
    vec![
        "kubectl".into(),
        "-n".into(),
        namespace.into(),
        "rollout".into(),
        "status".into(),
        format!("deployment/{deployment}"),
        format!("--timeout={}s", timeout.as_secs().max(1)),
    ]
}

pub fn deployment_get_args(namespace: &str, deployment: &str) -> Vec<String> {
    vec![
        "kubectl".into(),
        "-n".into(),
        namespace.into(),
        "get".into(),
        "deployment".into(),
        deployment.into(),
        "-o".into(),
        "json".into(),
    ]
}

pub fn pods_get_args(namespace: &str, deployment: &str) -> Vec<String> {
    vec![
        "kubectl".into(),
        "-n".into(),
        namespace.into(),
        "get".into(),
        "pods".into(),
        "-l".into(),
        format!("app.kubernetes.io/name={deployment}"),
        "-o".into(),
        "json".into(),
    ]
}

pub fn replicasets_get_args(namespace: &str, deployment: &str) -> Vec<String> {
    vec![
        "kubectl".into(),
        "-n".into(),
        namespace.into(),
        "get".into(),
        "replicasets".into(),
        "-l".into(),
        format!("app.kubernetes.io/name={deployment}"),
        "-o".into(),
        "json".into(),
    ]
}

pub fn last_log_args(namespace: &str, pod: &str, previous: bool) -> Vec<String> {
    let mut args = vec![
        "kubectl".into(),
        "-n".into(),
        namespace.into(),
        "logs".into(),
        pod.into(),
        format!("--tail={LAST_LOG_TAIL_LINES}"),
    ];
    if previous {
        args.push("--previous".into());
    }
    args
}

pub fn pod_events_args(namespace: &str, pod: &str) -> Vec<String> {
    vec![
        "kubectl".into(),
        "-n".into(),
        namespace.into(),
        "get".into(),
        "events".into(),
        "-o".into(),
        "json".into(),
        "--field-selector".into(),
        format!("involvedObject.name={pod}"),
    ]
}

/// Time left on the command deadline. `None` means the wait must fail closed.
pub fn remaining_timeout(deadline: Instant, now: Instant) -> Option<Duration> {
    deadline
        .checked_duration_since(now)
        .filter(|d| *d > Duration::ZERO)
}

/// Hosted Deployments to wait on. Remote URL-only entries have no Deployment.
pub fn connector_workloads(
    manifests: &[Value],
    urls: &BTreeMap<String, Value>,
) -> Vec<ConnectorWorkload> {
    let mut workloads = Vec::new();
    for obj in manifests {
        if obj.get("kind").and_then(Value::as_str) != Some("Deployment") {
            continue;
        }
        let Some(name) = obj
            .get("metadata")
            .and_then(|m| m.get("name"))
            .and_then(Value::as_str)
        else {
            continue;
        };
        if name.is_empty() {
            continue;
        }
        let connector = urls
            .iter()
            .find_map(|(connector, entry)| {
                let url = entry.get("url").and_then(Value::as_str)?;
                url_names_deployment(url, name).then_some(connector.clone())
            })
            .unwrap_or_else(|| name.to_string());
        workloads.push(ConnectorWorkload {
            connector,
            deployment: name.to_string(),
        });
    }
    workloads
}

fn terminal_reason(value: &str) -> Option<&'static str> {
    match value {
        "CrashLoopBackOff" => Some("CrashLoopBackOff"),
        "ImagePullBackOff" => Some("ImagePullBackOff"),
        "ErrImagePull" => Some("ErrImagePull"),
        "InvalidImageName" => Some("InvalidImageName"),
        "CreateContainerConfigError" => Some("CreateContainerConfigError"),
        "CreateContainerError" => Some("CreateContainerError"),
        "RunContainerError" => Some("RunContainerError"),
        "OOMKilled" => Some("OOMKilled"),
        "Error" => Some("Error"),
        "Evicted" => Some("Evicted"),
        "ContainerCannotRun" => Some("ContainerCannotRun"),
        "BackoffLimitExceeded" => Some("BackoffLimitExceeded"),
        "DeadlineExceeded" => Some("DeadlineExceeded"),
        "ProgressDeadlineExceeded" => Some("ProgressDeadlineExceeded"),
        _ => None,
    }
}

/// Kubelet secret or configmap cache sync that timed out. The container stays
/// in CreateContainerConfigError until the cache catches up, so the rollout is
/// still progressing. A missing object or key uses a different message.
fn config_error_is_cache_sync_timeout(message: &str) -> bool {
    let cache = message.contains("failed to sync secret cache")
        || message.contains("failed to sync configmap cache");
    cache && message.contains("timed out waiting for the condition")
}

/// Message on a Failed or CreateContainerConfigError event.
/// [`project_pod_events`] writes `Type Reason: message`.
fn failure_event_message(line: &str) -> Option<&str> {
    let line = line.trim();
    let (head, message) = line.split_once(": ")?;
    if message.is_empty() {
        return None;
    }
    let reason = head
        .rsplit_once(' ')
        .map(|(_, reason)| reason)
        .unwrap_or(head);
    if reason == "Failed" || reason == "CreateContainerConfigError" {
        Some(message)
    } else {
        None
    }
}

/// Events excuse an empty-message CreateContainerConfigError only when every
/// failure event is the cache sync timeout. Any other failure, including a
/// missing secret, configmap, or key beside an older timeout, stays terminal.
fn events_excuse_config_error(events: &str) -> bool {
    let mut saw_timeout = false;
    for line in events.lines() {
        let Some(message) = failure_event_message(line) else {
            continue;
        };
        if config_error_is_cache_sync_timeout(message) {
            saw_timeout = true;
        } else {
            return false;
        }
    }
    saw_timeout
}

/// Keep a CreateContainerConfigError in progress when its cause is the cache
/// sync timeout. Any other message, including a missing key, stays failed.
fn settle_config_error(
    observation: RolloutObservation,
    status_message: &str,
    events: Option<&str>,
) -> RolloutObservation {
    let RolloutObservation::Failed {
        reason: "CreateContainerConfigError",
        ..
    } = &observation
    else {
        return observation;
    };
    if config_error_is_cache_sync_timeout(status_message) {
        return RolloutObservation::Pending;
    }
    if status_message.is_empty() && events.is_some_and(events_excuse_config_error) {
        return RolloutObservation::Pending;
    }
    observation
}

fn container_state_message<'a>(container: &'a Value, state: &str) -> &'a str {
    container
        .pointer(&format!("/state/{state}/message"))
        .and_then(Value::as_str)
        .unwrap_or("")
}

/// Message on the named pod's CreateContainerConfigError, if that pod has one.
fn config_error_message<'a>(
    pods: &'a [Value],
    current_hash: Option<&str>,
    pod_name: &str,
) -> &'a str {
    for pod in pods.iter().filter(|pod| pod_is_current(pod, current_hash)) {
        if pod.pointer("/metadata/name").and_then(Value::as_str) != Some(pod_name) {
            continue;
        }
        for field in ["/status/containerStatuses", "/status/initContainerStatuses"] {
            let Some(list) = pod.pointer(field).and_then(Value::as_array) else {
                continue;
            };
            for container in list {
                for state in ["waiting", "terminated"] {
                    if container
                        .pointer(&format!("/state/{state}/reason"))
                        .and_then(Value::as_str)
                        == Some("CreateContainerConfigError")
                    {
                        return container_state_message(container, state);
                    }
                }
            }
        }
    }
    ""
}

fn replicaset_revision(rs: &Value) -> u64 {
    rs.pointer("/metadata/annotations")
        .and_then(Value::as_object)
        .and_then(|annotations| annotations.get("deployment.kubernetes.io/revision"))
        .and_then(Value::as_str)
        .and_then(|revision| revision.parse().ok())
        .unwrap_or(0)
}

/// Template hash of the newest ReplicaSet, so fail-fast ignores superseded pods.
pub fn current_template_hash(replicasets: &[Value]) -> Option<String> {
    replicasets
        .iter()
        .max_by_key(|rs| replicaset_revision(rs))
        .and_then(|rs| {
            rs.pointer("/metadata/labels/pod-template-hash")
                .and_then(Value::as_str)
                .map(str::to_string)
        })
}

fn pod_is_current(pod: &Value, current_hash: Option<&str>) -> bool {
    if pod
        .pointer("/metadata/deletionTimestamp")
        .and_then(Value::as_str)
        .is_some()
    {
        return false;
    }
    let Some(hash) = current_hash else {
        return true;
    };
    pod.pointer("/metadata/labels/pod-template-hash")
        .and_then(Value::as_str)
        == Some(hash)
}

fn pod_terminal_failure(pod: &Value) -> Option<RolloutObservation> {
    let name = pod
        .pointer("/metadata/name")
        .and_then(Value::as_str)
        .filter(|name| !name.is_empty())
        .map(str::to_string);
    for field in ["/status/containerStatuses", "/status/initContainerStatuses"] {
        let Some(list) = pod.pointer(field).and_then(Value::as_array) else {
            continue;
        };
        for container in list {
            for pointer in ["/state/waiting/reason", "/state/terminated/reason"] {
                let Some(reason) = container
                    .pointer(pointer)
                    .and_then(Value::as_str)
                    .and_then(terminal_reason)
                else {
                    continue;
                };
                if reason == "CreateContainerConfigError" {
                    let state = if pointer.contains("/waiting/") {
                        "waiting"
                    } else {
                        "terminated"
                    };
                    if config_error_is_cache_sync_timeout(container_state_message(container, state))
                    {
                        continue;
                    }
                }
                return Some(RolloutObservation::Failed {
                    reason,
                    pod: name.clone(),
                });
            }
        }
    }
    None
}

fn deployment_progress_deadline(deployment: &Value) -> Option<RolloutObservation> {
    let generation = deployment
        .pointer("/metadata/generation")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let observed = deployment
        .pointer("/status/observedGeneration")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    if generation > 0 && observed < generation {
        return None;
    }
    let conditions = deployment
        .pointer("/status/conditions")
        .and_then(Value::as_array)?;
    for cond in conditions {
        if cond.get("type").and_then(Value::as_str) == Some("Progressing")
            && cond.get("reason").and_then(Value::as_str) == Some("ProgressDeadlineExceeded")
        {
            return Some(RolloutObservation::Failed {
                reason: "ProgressDeadlineExceeded",
                pod: None,
            });
        }
    }
    None
}

/// Classify a Deployment plus its pods. Message text is not copied into the
/// observation. A CreateContainerConfigError whose message is the kubelet
/// secret or configmap cache sync timeout is still progressing; every other
/// terminal reason fails immediately.
///
/// `current_hash` is the newest ReplicaSet `pod-template-hash`. Terminal pod
/// reasons are taken only from that revision, so a crashlooping predecessor
/// cannot fail a corrective rollout. Ready requires the current generation to
/// be observed and updated, not merely leftover readyReplicas from old pods.
pub fn observe_rollout(
    deployment: &Value,
    pods: &[Value],
    current_hash: Option<&str>,
) -> RolloutObservation {
    for pod in pods.iter().filter(|pod| pod_is_current(pod, current_hash)) {
        if let Some(failed) = pod_terminal_failure(pod) {
            return failed;
        }
    }
    if let Some(failed) = deployment_progress_deadline(deployment) {
        return failed;
    }
    let generation = deployment
        .pointer("/metadata/generation")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let observed = deployment
        .pointer("/status/observedGeneration")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let wanted = deployment
        .pointer("/spec/replicas")
        .and_then(Value::as_u64)
        .unwrap_or(1);
    let updated = deployment
        .pointer("/status/updatedReplicas")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let ready = deployment
        .pointer("/status/readyReplicas")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let available = deployment
        .pointer("/status/availableReplicas")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let total = deployment
        .pointer("/status/replicas")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    // kubectl rollout status: updatedReplicas and availableReplicas meet spec,
    // and no extra old replicas remain (status.replicas <= updatedReplicas).
    if wanted > 0
        && observed >= generation
        && updated >= wanted
        && ready >= wanted
        && available >= wanted
        && total <= updated
    {
        RolloutObservation::Ready
    } else {
        RolloutObservation::Pending
    }
}

/// Bound and redact a pod log excerpt. Secret values are replaced first.
pub fn redact_last_log(text: &str, secret_values: &BTreeMap<String, String>) -> String {
    let mut out = text.to_string();
    let mut values: Vec<&String> = secret_values
        .values()
        .filter(|value| !value.is_empty())
        .collect();
    values.sort_by_key(|value| std::cmp::Reverse(value.len()));
    for value in values {
        out = out.replace(value, "[REDACTED]");
    }
    static PATTERNS: OnceLock<[Regex; 3]> = OnceLock::new();
    let patterns = PATTERNS.get_or_init(|| {
        [
            Regex::new(r"(?i)(authorization:\s*bearer\s+)\S+").expect("bearer regex"),
            Regex::new(r"(?i)((?:api[_-]?key|secret|token|password)\s*[=:]\s*)\S+")
                .expect("assignment regex"),
            Regex::new(r#"(?i)("(?:api[_-]?key|secret|token|password)"\s*:\s*")[^"]*"#)
                .expect("json field regex"),
        ]
    });
    for re in patterns {
        out = re.replace_all(&out, "${1}[REDACTED]").into_owned();
    }
    out = crate::schema_window::redact_probe_text(&out);
    let lines: Vec<&str> = out.lines().collect();
    let clipped = if lines.len() > LAST_LOG_TAIL_LINES {
        lines[lines.len() - LAST_LOG_TAIL_LINES..].join("\n")
    } else {
        out.trim_end().to_string()
    };
    let mut bounded: String = clipped.chars().take(LAST_LOG_MAX_CHARS).collect();
    if clipped.chars().count() > LAST_LOG_MAX_CHARS {
        bounded.push_str("\n...");
    }
    bounded
}

fn excerpt_or_omit(text: &str, secret_values: &BTreeMap<String, String>) -> Option<String> {
    let redacted = redact_last_log(text, secret_values);
    if secret_values
        .values()
        .any(|value| !value.is_empty() && redacted.contains(value))
    {
        return None;
    }
    if redacted.trim().is_empty() {
        None
    } else {
        Some(redacted)
    }
}

fn event_text<'a>(event: &'a Value, field: &str) -> Option<&'a str> {
    event
        .get(field)
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
}

pub fn project_pod_events(document: &Value, pod: &str) -> String {
    let Some(items) = document.get("items").and_then(Value::as_array) else {
        return String::new();
    };
    let mut lines = Vec::new();
    for event in items {
        if event
            .get("involvedObject")
            .and_then(|object| object.get("name"))
            .and_then(Value::as_str)
            != Some(pod)
        {
            continue;
        }
        let Some(event_type) = event_text(event, "type") else {
            continue;
        };
        let Some(reason) = event_text(event, "reason") else {
            continue;
        };
        let Some(message) = event_text(event, "message") else {
            continue;
        };
        lines.push(format!("{event_type} {reason}: {message}"));
    }
    lines.join("\n")
}

pub fn sanitized_pod_events(
    document: &Value,
    pod: &str,
    secret_values: &BTreeMap<String, String>,
) -> Option<String> {
    excerpt_or_omit(&project_pod_events(document, pod), secret_values)
}

/// Nonzero connector rollout failure. Names the connector and the recovery command.
pub fn rollout_failure(
    connector: &str,
    namespace: &str,
    deployment: &str,
    reason: &str,
    excerpt: Option<&str>,
    events: Option<&str>,
) -> anyhow::Error {
    let mut message = format!("connector {connector} did not become ready ({reason})");
    if let Some(events) = events.map(str::trim).filter(|events| !events.is_empty()) {
        message.push_str("\npod events:\n");
        message.push_str(events);
    }
    if let Some(excerpt) = excerpt.map(str::trim).filter(|excerpt| !excerpt.is_empty()) {
        message.push_str("\nlast log:\n");
        message.push_str(excerpt);
    }
    anyhow::Error::from(
        crate::exit::CliError::failure(message).with_fix(format!(
            "inspect with `kubectl -n {namespace} logs deploy/{deployment} --tail=50`, then fix connectors.yaml and re-run `curie cluster deploy`. The agent/version may already exist; this is not a healthy connector deploy and was not rolled back."
        )),
    )
}

async fn run_bounded(
    argv: &[String],
    stdin: Option<&str>,
    budget: Duration,
) -> Result<(bool, String, String)> {
    match tokio::time::timeout(budget.max(Duration::from_millis(50)), run(argv, stdin)).await {
        Ok(result) => result,
        Err(_) => anyhow::bail!("kubectl timed out after {}s", budget.as_secs()),
    }
}

fn timed_out(err: &anyhow::Error) -> bool {
    err.to_string().contains("kubectl timed out")
}

async fn kubectl_list(
    target: &ClusterTarget,
    argv: &[String],
    workload: &ConnectorWorkload,
    namespace: &str,
    deadline: Instant,
) -> Result<Option<Value>> {
    let Some(budget) = remaining_timeout(deadline, Instant::now()) else {
        return Err(rollout_failure(
            &workload.connector,
            namespace,
            &workload.deployment,
            "timeout",
            None,
            None,
        ));
    };
    match run_bounded(
        &target.args(argv),
        None,
        budget.min(Duration::from_secs(10)),
    )
    .await
    {
        Ok((true, out, _)) => Ok(serde_json::from_str(&out).ok()),
        Ok((false, _, err)) if err.contains("NotFound") || err.contains("not found") => Ok(None),
        Ok((false, _, _)) => Err(rollout_failure(
            &workload.connector,
            namespace,
            &workload.deployment,
            "observe",
            None,
            None,
        )),
        Err(err) if timed_out(&err) => Err(rollout_failure(
            &workload.connector,
            namespace,
            &workload.deployment,
            "timeout",
            None,
            None,
        )),
        Err(_) => Err(rollout_failure(
            &workload.connector,
            namespace,
            &workload.deployment,
            "observe",
            None,
            None,
        )),
    }
}

fn list_items(doc: Option<Value>) -> Vec<Value> {
    doc.and_then(|list| list.get("items").cloned())
        .and_then(|items| items.as_array().cloned())
        .unwrap_or_default()
}

async fn observe_one(
    target: &ClusterTarget,
    namespace: &str,
    workload: &ConnectorWorkload,
    secret_values: &BTreeMap<String, String>,
    deadline: Instant,
) -> Result<RolloutObservation> {
    let Some(deployment) = kubectl_list(
        target,
        &deployment_get_args(namespace, &workload.deployment),
        workload,
        namespace,
        deadline,
    )
    .await?
    else {
        return Ok(RolloutObservation::Pending);
    };
    let replicasets = list_items(
        kubectl_list(
            target,
            &replicasets_get_args(namespace, &workload.deployment),
            workload,
            namespace,
            deadline,
        )
        .await?,
    );
    let current_hash = current_template_hash(&replicasets);
    let pods = list_items(
        kubectl_list(
            target,
            &pods_get_args(namespace, &workload.deployment),
            workload,
            namespace,
            deadline,
        )
        .await?,
    );
    let observation = observe_rollout(&deployment, &pods, current_hash.as_deref());
    let pod_name = match &observation {
        RolloutObservation::Failed {
            reason: "CreateContainerConfigError",
            pod: Some(pod_name),
        } => pod_name.clone(),
        _ => return Ok(observation),
    };
    // A populated message was already classified. An empty message can still
    // be the cache sync timeout, which shows up on the pod events.
    let message = config_error_message(&pods, current_hash.as_deref(), &pod_name);
    if !message.is_empty() {
        return Ok(observation);
    }
    let events = pod_events_excerpt(target, namespace, &pod_name, secret_values, deadline).await;
    Ok(settle_config_error(observation, message, events.as_deref()))
}

async fn last_log_excerpt(
    target: &ClusterTarget,
    namespace: &str,
    pod: &str,
    secret_values: &BTreeMap<String, String>,
    deadline: Instant,
) -> Option<String> {
    let budget = remaining_timeout(deadline, Instant::now())?;
    let current = run_bounded(
        &target.args(&last_log_args(namespace, pod, false)),
        None,
        budget.min(Duration::from_secs(10)),
    )
    .await
    .ok();
    let raw = match current {
        Some((true, out, _)) if !out.trim().is_empty() => out,
        _ => {
            let budget = remaining_timeout(deadline, Instant::now())?;
            let previous = run_bounded(
                &target.args(&last_log_args(namespace, pod, true)),
                None,
                budget.min(Duration::from_secs(10)),
            )
            .await
            .ok()?;
            if !previous.0 || previous.1.trim().is_empty() {
                return None;
            }
            previous.1
        }
    };
    excerpt_or_omit(&raw, secret_values)
}

async fn pod_events_excerpt(
    target: &ClusterTarget,
    namespace: &str,
    pod: &str,
    secret_values: &BTreeMap<String, String>,
    deadline: Instant,
) -> Option<String> {
    let budget = remaining_timeout(deadline, Instant::now())?;
    let (ok, out, _) = run_bounded(
        &target.args(&pod_events_args(namespace, pod)),
        None,
        budget.min(Duration::from_secs(10)),
    )
    .await
    .ok()?;
    if !ok {
        return None;
    }
    let document = serde_json::from_str::<Value>(&out).ok()?;
    sanitized_pod_events(&document, pod, secret_values)
}

/// Wait until every hosted connector Deployment is Ready, or fail named.
pub async fn wait_for_connector_rollouts(
    target: &ClusterTarget,
    namespace: &str,
    workloads: &[ConnectorWorkload],
    secret_values: &BTreeMap<String, String>,
    deadline: Instant,
) -> Result<()> {
    if workloads.is_empty() {
        return Ok(());
    }
    let ui = crate::ui::ui();
    let remaining_s = remaining_timeout(deadline, Instant::now())
        .unwrap_or(Duration::ZERO)
        .as_secs();
    ui.note(&format!(
        "waiting for {} connector rollout(s), deadline {remaining_s}s",
        workloads.len()
    ));
    let mut pending: Vec<ConnectorWorkload> = workloads.to_vec();
    loop {
        if remaining_timeout(deadline, Instant::now()).is_none() {
            let first = &pending[0];
            return Err(rollout_failure(
                &first.connector,
                namespace,
                &first.deployment,
                "timeout",
                None,
                None,
            ));
        }
        let mut still = Vec::new();
        for workload in pending {
            match observe_one(target, namespace, &workload, secret_values, deadline).await? {
                RolloutObservation::Ready => {
                    ui.note(&format!("connector {}: ready", workload.connector));
                }
                RolloutObservation::Pending => still.push(workload),
                RolloutObservation::Failed { reason, pod } => {
                    let (excerpt, events) = match pod.as_deref() {
                        Some(pod) => (
                            last_log_excerpt(target, namespace, pod, secret_values, deadline).await,
                            pod_events_excerpt(target, namespace, pod, secret_values, deadline)
                                .await,
                        ),
                        None => (None, None),
                    };
                    return Err(rollout_failure(
                        &workload.connector,
                        namespace,
                        &workload.deployment,
                        reason,
                        excerpt.as_deref(),
                        events.as_deref(),
                    ));
                }
            }
        }
        if still.is_empty() {
            return Ok(());
        }
        pending = still;
        let Some(remaining) = remaining_timeout(deadline, Instant::now()) else {
            continue;
        };
        tokio::time::sleep(remaining.min(Duration::from_secs(2))).await;
    }
}

/// `kubectl delete` argv for owned objects of `kind` that are no longer declared.
///
/// Scoped by the owner label AND by name, so it can only ever remove objects
/// this command created for this agent. A prune that selected on the label
/// alone would delete a concurrently-deploying agent's objects.
pub fn prune_args(namespace: &str, agent_name: &str, keep: &[String]) -> Vec<String> {
    let mut args: Vec<String> = vec![
        "kubectl".into(),
        "-n".into(),
        namespace.into(),
        "delete".into(),
        // `secret` is in here deliberately. Dropping a connector from
        // connectors.yaml must take its credential with it -- a Secret left
        // behind is a live token nothing references and nobody notices.
        "deployment,service,networkpolicy,secret".into(),
        "-l".into(),
        format!("{}={}", OWNER_LABEL, owner_value(agent_name)),
        "--ignore-not-found".into(),
    ];
    // `kubectl delete -l` has no "except these" flag, so exclusion rides as a
    // field selector on name. It MUST be one comma-separated flag: kubectl
    // takes the last --field-selector and silently discards earlier ones, so
    // repeating the flag would exclude only the final object and delete the
    // rest -- pruning away the connectors just applied.
    if !keep.is_empty() {
        let excluded: Vec<String> = keep.iter().map(|n| format!("metadata.name!={n}")).collect();
        args.push(format!("--field-selector={}", excluded.join(",")));
    }
    args
}

/// Object names in a rendered set, used to build the prune exclusion.
pub fn object_names(manifests: &[Value]) -> Vec<String> {
    manifests
        .iter()
        .filter_map(|o| {
            o.get("metadata")
                .and_then(|m| m.get("name"))
                .and_then(|n| n.as_str())
                .map(str::to_string)
        })
        .collect()
}

/// Keys whose VALUES this command must resolve, and the Secret to put them in.
///
/// Taken from what the API DECLARED, not inferred from the manifests. Since
/// #1163 a connector may reference a Secret provisioned out of band, and its
/// key appears in the rendered `secretKeyRef` exactly like an owned one --
/// indistinguishable by shape. Inferring would try to resolve a credential
/// this caller may not have, and by design should not: the whole point of the
/// reference form is that the deploy path never handles it.
pub fn owned_secret(name: &str, keys: &[String]) -> Option<(String, Vec<String>)> {
    if name.is_empty() || keys.is_empty() {
        return None;
    }
    let mut keys = keys.to_vec();
    keys.sort();
    Some((name.to_string(), keys))
}

/// The Secret carrying resolved connector credentials.
///
/// `stringData` so kubectl does the base64; values reach it over stdin, never
/// argv. `kubectl create secret --from-literal` would put every credential in
/// the process table, where any local user can read it off `ps`.
pub fn render_secret(
    name: &str,
    namespace: &str,
    values: &std::collections::BTreeMap<String, String>,
) -> Value {
    serde_json::json!({
        "apiVersion": "v1",
        "kind": "Secret",
        "type": "Opaque",
        "metadata": {"name": name, "namespace": namespace},
        "stringData": values,
    })
}

/// `kubectl` argv reading the release's rendered `app.kubernetes.io/name`.
///
/// Read from the cluster, not re-derived from chart values. That label is what
/// Rail 1's default-deny egress selects on, so taking it from the objects the
/// chart actually rendered means the connector's allow-rule matches by
/// construction -- a second derivation could disagree, and a NetworkPolicy that
/// selects nothing fails silently (ADR-0067).
pub fn app_name_args(namespace: &str, release: &str) -> Vec<String> {
    vec![
        "kubectl".into(),
        "-n".into(),
        namespace.into(),
        "get".into(),
        "deployment".into(),
        "-l".into(),
        format!("app.kubernetes.io/instance={release}"),
        "-o".into(),
        r"jsonpath={.items[0].metadata.labels.app\.kubernetes\.io/name}".into(),
    ]
}

/// `kubectl` argv for the current kubeconfig's cluster identity material.
pub fn kubeconfig_view_args() -> Vec<String> {
    vec![
        "kubectl".into(),
        "config".into(),
        "view".into(),
        "--minify".into(),
        "--raw".into(),
        "-o".into(),
        "json".into(),
    ]
}

/// `kubectl` argv that lists a Secret without decoding its values on this side.
pub fn get_secret_args(namespace: &str, name: &str) -> Vec<String> {
    vec![
        "kubectl".into(),
        "-n".into(),
        namespace.into(),
        "get".into(),
        "secret".into(),
        name.into(),
        "-o".into(),
        "json".into(),
    ]
}

/// A captured kubeconfig target. Connector reads and writes always name this
/// snapshot explicitly, never a subsequently changed ambient context.
#[derive(Clone, Debug)]
pub struct ClusterTarget {
    pub scope: SecretScope,
    kubeconfig: Arc<tempfile::NamedTempFile>,
}

impl ClusterTarget {
    fn args(&self, argv: &[String]) -> Vec<String> {
        let mut result = vec![
            "kubectl".into(),
            "--kubeconfig".into(),
            self.kubeconfig.path().display().to_string(),
        ];
        result.extend(argv.iter().skip(1).cloned());
        result
    }

    async fn revalidate_ambient_binding(&self) -> Result<()> {
        if discover_cluster_identity().await? != self.scope.cluster_identity {
            anyhow::bail!(
                "current kubectl context no longer matches the connector target {}; refusing to mutate the captured target",
                self.scope.describe()
            );
        }
        Ok(())
    }
}

/// Fingerprint of the kube-apiserver this kubeconfig currently points at.
///
/// SHA-256 of `server` plus CA material so two clusters with the same release
/// name still differ. The digest is the stored identity; the raw CA PEM is never
/// retained as the key.
pub fn cluster_identity_from_kubeconfig_view(view: &Value) -> Result<String> {
    let cluster = view
        .get("clusters")
        .and_then(|clusters| clusters.as_array())
        .and_then(|clusters| clusters.first())
        .and_then(|entry| entry.get("cluster"))
        .ok_or_else(|| {
            crate::exit::usage(
                "kubectl config view returned no cluster; cannot scope connector secrets",
            )
        })?;
    let server = cluster.get("server").and_then(Value::as_str).unwrap_or("");
    let ca = cluster
        .get("certificate-authority-data")
        .and_then(Value::as_str)
        .or_else(|| cluster.get("certificate-authority").and_then(Value::as_str))
        .unwrap_or("");
    if server.is_empty() && ca.is_empty() {
        return Err(crate::exit::usage(
            "kubectl config view has no server or certificate authority; cannot scope connector secrets",
        ));
    }
    let mut hasher = Sha256::new();
    hasher.update(server.as_bytes());
    hasher.update(b"\n");
    hasher.update(ca.as_bytes());
    let digest = hasher
        .finalize()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<String>();
    Ok(format!("ca:{digest}"))
}

/// Key names present on a live Secret object. Values (base64 or plaintext) are
/// discarded so replacement detection cannot leak them into logs.
pub fn secret_key_names(obj: &Value) -> BTreeSet<String> {
    let mut keys = BTreeSet::new();
    for field in ["data", "stringData"] {
        if let Some(map) = obj.get(field).and_then(Value::as_object) {
            keys.extend(map.keys().cloned());
        }
    }
    keys
}

/// Serialize a manifest list as a single JSON `List` for one apply invocation.
pub fn as_list_document(manifests: &[Value]) -> Result<String> {
    let doc = serde_json::json!({
        "apiVersion": "v1",
        "kind": "List",
        "items": manifests,
    });
    serde_json::to_string(&doc).context("serializing connector manifests")
}

/// Whether an mcp_entry URL names this Deployment's Service.
///
/// Same host match the rollout wait uses (`connector_workloads`): the
/// Service DNS is `<deployment>.<namespace>.svc.cluster.local`. Shared by
/// #2350 and #2352. Do not treat a missing match as a capability-probe
/// failure (#2519).
fn url_names_deployment(url: &str, deployment: &str) -> bool {
    let rest = url.split_once("://").map(|(_, rest)| rest).unwrap_or(url);
    let hostport = rest.split('/').next().unwrap_or(rest);
    let host = hostport.rsplit('@').next().unwrap_or(hostport);
    let host = host.split(':').next().unwrap_or(host);
    host == deployment || host.starts_with(&format!("{deployment}."))
}

fn mcp_join_prefix(release: &str, agent: &str) -> String {
    format!("{release}-{agent}-mcp-")
}

/// Hosted Deployments whose Service is not in `mcp_entries` (#2352).
///
/// This is the mounted-*declaration* check, not tool-surface discovery: a
/// matching URL means Curie derived the MCP entry the runner will inject.
/// Empty Bearer expansion and probe failure stay #2519. Hosted *readiness*
/// (rollout) stays #2350. A hosted connector with a matching entry must not
/// warn: that is the shipped 0.8.6+ mount path, not the 0.8.5 silence.
pub fn hosted_unmounted_connectors(
    manifests: &[Value],
    mcp_entries: &BTreeMap<String, Value>,
    release: &str,
    agent: &str,
) -> Vec<String> {
    let prefix = mcp_join_prefix(release, agent);
    let mut names = Vec::new();
    for obj in manifests {
        if obj.get("kind").and_then(Value::as_str) != Some("Deployment") {
            continue;
        }
        let Some(name) = obj
            .get("metadata")
            .and_then(|m| m.get("name"))
            .and_then(Value::as_str)
        else {
            continue;
        };
        if name.is_empty() {
            continue;
        }
        if mcp_entries.iter().any(|(_, entry)| {
            entry
                .get("url")
                .and_then(Value::as_str)
                .is_some_and(|url| url_names_deployment(url, name))
        }) {
            continue;
        }
        let connector = name.strip_prefix(&prefix).unwrap_or(name);
        names.push(connector.to_string());
    }
    names.sort();
    names.dedup();
    names
}

/// Loud warning for connectors that were hosted but not declared mounted.
pub fn hosted_unmounted_warning(names: &[String]) -> Option<String> {
    match names {
        [] => None,
        [one] => Some(format!(
            "connector {one} was hosted but not mounted into the agent's MCP declaration"
        )),
        many => Some(format!(
            "connectors {} were hosted but not mounted into the agent's MCP declaration",
            many.join(", ")
        )),
    }
}

/// Human deploy report: warnings first, then URL notes for mounted entries.
pub fn connector_report_lines(synced: &ConnectorSync) -> (Vec<String>, Vec<String>) {
    let mut warnings = Vec::new();
    let mut notes = Vec::new();
    if let Some(msg) = hosted_unmounted_warning(&synced.hosted_unmounted) {
        warnings.push(msg);
    }
    for (name, url) in &synced.urls {
        if synced.hosted_unmounted.iter().any(|n| n == name) {
            continue;
        }
        notes.push(format!("connector {name}: {url}"));
    }
    (warnings, notes)
}

/// Emit the deploy-time hosted vs mounted-declaration report.
pub fn report_connector_sync(synced: &ConnectorSync) {
    let ui = crate::ui::ui();
    let (warnings, notes) = connector_report_lines(synced);
    for msg in warnings {
        ui.warn(&msg);
    }
    for msg in notes {
        ui.note(&msg);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn objs() -> Vec<Value> {
        vec![
            json!({"apiVersion":"v1","kind":"Service","metadata":{"name":"r-mcp-g"}}),
            json!({"apiVersion":"apps/v1","kind":"Deployment",
                   "metadata":{"name":"r-mcp-g","labels":{"existing":"kept"}}}),
        ]
    }

    #[test]
    fn secret_digest_is_sha256_of_canonical_json() {
        let mut values = BTreeMap::new();
        values.insert("b".to_string(), "two".to_string());
        values.insert("a".to_string(), "one".to_string());
        let mut manifest = json!({
            "kind": "Deployment",
            "spec": {"template": {"metadata": {}, "spec": {"containers": [{
                "env": [
                    {"valueFrom": {"secretKeyRef": {"name": "owned", "key": "b"}}},
                    {"valueFrom": {"secretKeyRef": {"name": "owned", "key": "a"}}}
                ]
            }]}}}
        });
        stamp_secret_digests(std::slice::from_mut(&mut manifest), "owned", &values);
        let encoded = serde_json::to_vec(&serde_json::json!({"a": "one", "b": "two"})).unwrap();
        let expect = hex_sha256(&encoded);
        let got = manifest
            .pointer("/spec/template/metadata/annotations")
            .and_then(|annotations| annotations.get(CONNECTOR_SECRET_DIGEST))
            .and_then(|value| value.as_str())
            .unwrap();
        if got != expect {
            panic!("digest algorithm mismatch");
        }
    }

    #[test]
    fn owner_label_is_stamped_without_dropping_existing_labels() {
        let out = label_objects(&objs(), "acme-bot");
        let dep = &out[1]["metadata"]["labels"];
        assert_eq!(dep[OWNER_LABEL], "acme-bot");
        assert_eq!(dep["existing"], "kept", "renderer labels must survive");
    }

    #[test]
    fn objects_with_no_labels_map_still_get_the_owner() {
        let out = label_objects(&objs(), "acme-bot");
        assert_eq!(out[0]["metadata"]["labels"][OWNER_LABEL], "acme-bot");
    }

    #[test]
    fn prune_is_scoped_to_this_agent_not_all_connectors() {
        // Selecting on the label alone would delete a concurrently-deploying
        // agent's objects -- both are "connector objects".
        let args = prune_args("ns", "acme-bot", &[]);
        assert!(args.contains(&format!("{OWNER_LABEL}=acme-bot")));
        assert!(!args.iter().any(|a| a == OWNER_LABEL));
    }

    #[test]
    fn prune_excludes_every_applied_object_in_one_flag() {
        // kubectl keeps only the LAST --field-selector and silently drops the
        // rest, so repeating the flag would exclude one object and prune the
        // others -- deleting the connectors this deploy just applied.
        let keep = vec!["a".to_string(), "b".to_string()];
        let args = prune_args("ns", "acme-bot", &keep);
        let selectors: Vec<&String> = args
            .iter()
            .filter(|a| a.starts_with("--field-selector"))
            .collect();
        assert_eq!(selectors.len(), 1, "must be a single flag: {args:?}");
        assert_eq!(
            selectors[0],
            "--field-selector=metadata.name!=a,metadata.name!=b"
        );
    }

    #[test]
    fn prune_with_nothing_declared_removes_everything_owned() {
        // The connector was deleted from connectors.yaml: its Deployment,
        // Service, and two NetworkPolicies must go, or a pod keeps running with a
        // credential mounted and nothing referencing it.
        let args = prune_args("ns", "acme-bot", &[]);
        assert!(!args.iter().any(|a| a.starts_with("--field-selector")));
        assert!(args.contains(&"deployment,service,networkpolicy,secret".to_string()));
    }

    #[test]
    fn manifests_serialize_as_one_list_document() {
        let doc = as_list_document(&objs()).unwrap();
        let parsed: Value = serde_json::from_str(&doc).unwrap();
        assert_eq!(parsed["kind"], "List");
        assert_eq!(parsed["items"].as_array().unwrap().len(), 2);
    }

    #[test]
    fn prune_removes_the_secret_too_when_a_connector_is_dropped() {
        // A Secret left behind is a live credential nothing references. Deleting
        // the Deployment but keeping its token is the leak this whole prune
        // exists to close, so `secret` must be in the kind list.
        let args = prune_args("ns", "acme-bot", &[]);
        let kinds = args.iter().find(|a| a.contains("deployment")).unwrap();
        assert!(kinds.contains("secret"), "kinds were: {kinds}");
    }

    #[test]
    fn only_curie_owned_keys_are_resolved_locally() {
        // Since #1163 a referenced Secret's key appears in the rendered
        // secretKeyRef exactly like an owned one. Resolving it here would try
        // to read a credential this caller may not have -- and by design
        // should not, since the reference form exists so the deploy path never
        // handles it. The API says which keys are ours; we do not guess.
        let (name, keys) = owned_secret("curie-owned", &["OWNED".to_string()]).unwrap();
        assert_eq!(name, "curie-owned");
        assert_eq!(keys, vec!["OWNED".to_string()]);
    }

    #[test]
    fn a_connector_whose_secrets_are_all_referenced_needs_no_secret_object() {
        // Every credential lives in a Secret someone else provisioned, so this
        // deploy creates none -- which is the property that lets a reconciler
        // apply the same connector without holding any credential (ADR-0090).
        assert!(owned_secret("curie-owned", &[]).is_none());
    }

    #[test]
    fn a_connector_with_no_secrets_at_all_needs_no_secret_object() {
        assert!(owned_secret("", &[]).is_none());
    }

    #[test]
    fn secret_values_ride_string_data_never_argv() {
        // `kubectl create secret --from-literal` puts every credential in the
        // process table, readable by any local user off `ps`. This travels on
        // stdin instead, so the value appears in no argv at all.
        let mut v = std::collections::BTreeMap::new();
        v.insert("TOKEN".to_string(), "s3cret".to_string());
        let obj = render_secret("r-a-connector-secrets", "ns", &v);
        assert_eq!(obj["stringData"]["TOKEN"], "s3cret");
        assert!(!apply_args("ns").iter().any(|a| a.contains("s3cret")));
        assert!(!connector_apply_args("ns")
            .iter()
            .any(|a| a.contains("s3cret")));
    }

    #[test]
    fn the_secret_is_kept_not_pruned_by_the_deploy_that_wrote_it() {
        let mut v = std::collections::BTreeMap::new();
        v.insert("TOKEN".to_string(), "x".to_string());
        let objs = vec![render_secret("r-a-connector-secrets", "ns", &v)];
        let keep = object_names(&label_objects(&objs, "a"));
        let args = prune_args("ns", "a", &keep);
        assert!(args
            .iter()
            .any(|a| a.contains("metadata.name!=r-a-connector-secrets")));
    }

    #[test]
    fn app_name_is_read_from_the_release_not_guessed() {
        // Rail 1's default-deny selects on the label the chart rendered. Taking
        // it from the cluster makes the connector's allow-rule match by
        // construction; a second derivation could disagree, and a NetworkPolicy
        // that selects nothing fails silently.
        let args = app_name_args("ns", "myrel");
        assert!(args.contains(&"app.kubernetes.io/instance=myrel".to_string()));
        assert!(args
            .iter()
            .any(|a| a.contains("app\\.kubernetes\\.io/name")));
    }

    #[test]
    fn apply_reads_from_stdin_so_nothing_touches_disk() {
        let args = apply_args("ns");
        assert_eq!(args.last().unwrap(), "-");
        let args = connector_apply_args("ns");
        let file = args.iter().position(|a| a == "-f").unwrap();
        assert_eq!(args[file + 1], "-");
    }

    #[test]
    fn connector_apply_differs_from_client_side_apply_only_by_server_side_flags() {
        let client = apply_args("ns");
        let server = connector_apply_args("ns");
        assert_eq!(&server[..client.len()], client.as_slice());
        assert_eq!(
            &server[client.len()..],
            [
                "--server-side",
                "--force-conflicts",
                "--field-manager=curie-cli-connectors"
            ]
        );
    }

    #[test]
    fn cluster_identity_changes_when_the_ca_changes() {
        let a = json!({
            "clusters": [{"cluster": {
                "server": "https://cluster-a.example.com",
                "certificate-authority-data": "Y2EtYQ=="
            }}]
        });
        let b = json!({
            "clusters": [{"cluster": {
                "server": "https://cluster-b.example.com",
                "certificate-authority-data": "Y2EtYg=="
            }}]
        });
        let id_a = cluster_identity_from_kubeconfig_view(&a).unwrap();
        let id_b = cluster_identity_from_kubeconfig_view(&b).unwrap();
        assert!(id_a.starts_with("ca:"));
        assert_ne!(id_a, id_b);
        assert!(!id_a.contains("example.com"));
        assert!(!id_a.contains("Y2Et"));
    }

    #[test]
    fn secret_key_names_ignore_values() {
        let obj = json!({
            "data": {"K8S_WRITE_KUBECONFIG": "dG9rZW4tYQ=="},
            "stringData": {"OTHER": "should-not-appear-as-a-logged-value"}
        });
        let keys = secret_key_names(&obj);
        assert!(keys.contains("K8S_WRITE_KUBECONFIG"));
        assert!(keys.contains("OTHER"));
        let rendered = format!("{keys:?}");
        assert!(!rendered.contains("dG9rZW4"));
        assert!(!rendered.contains("should-not-appear"));
    }

    #[test]
    fn get_secret_args_do_not_decode_values() {
        let args = get_secret_args("curie", "acme-bot-connector-secrets");
        assert!(args.contains(&"json".to_string()));
        assert!(!args.iter().any(|a| a.contains("go-template")));
    }

    fn deploy_status(replicas: u64, ready: u64, available: u64) -> Value {
        json!({
            "metadata": {"generation": 1},
            "spec": {"replicas": replicas},
            "status": {
                "observedGeneration": 1,
                "replicas": replicas,
                "updatedReplicas": replicas,
                "readyReplicas": ready,
                "availableReplicas": available,
            }
        })
    }

    fn pod_waiting(name: &str, reason: &str) -> Value {
        json!({
            "metadata": {"name": name},
            "status": {
                "containerStatuses": [{
                    "name": "server",
                    "state": {"waiting": {"reason": reason, "message": "should-never-surface"}}
                }]
            }
        })
    }

    #[test]
    fn no_connectors_yield_no_workloads() {
        assert!(connector_workloads(&[], &BTreeMap::new()).is_empty());
    }

    #[test]
    fn ready_replicas_are_healthy() {
        assert_eq!(
            observe_rollout(&deploy_status(1, 1, 1), &[], None),
            RolloutObservation::Ready
        );
    }

    #[test]
    fn leftover_ready_replicas_are_not_the_new_revision() {
        let stale = json!({
            "metadata": {"generation": 2},
            "spec": {"replicas": 1},
            "status": {
                "observedGeneration": 1,
                "replicas": 1,
                "updatedReplicas": 0,
                "readyReplicas": 1,
                "availableReplicas": 1,
            }
        });
        assert_eq!(
            observe_rollout(&stale, &[], None),
            RolloutObservation::Pending
        );
    }

    #[test]
    fn overlapping_old_ready_pod_is_not_the_new_revision() {
        let overlapping = json!({
            "metadata": {"generation": 2},
            "spec": {"replicas": 1},
            "status": {
                "observedGeneration": 2,
                "replicas": 2,
                "updatedReplicas": 1,
                "readyReplicas": 1,
                "availableReplicas": 1,
            }
        });
        assert_eq!(
            observe_rollout(
                &overlapping,
                &[json!({
                    "metadata": {
                        "name": "new-pod",
                        "labels": {"pod-template-hash": "newhash"}
                    },
                    "status": {
                        "containerStatuses": [{
                            "name": "server",
                            "state": {"waiting": {"reason": "ContainerCreating"}}
                        }]
                    }
                })],
                Some("newhash"),
            ),
            RolloutObservation::Pending
        );
    }

    fn pod_waiting_message(name: &str, reason: &str, message: &str) -> Value {
        json!({
            "metadata": {"name": name},
            "status": {
                "containerStatuses": [{
                    "name": "server",
                    "state": {"waiting": {"reason": reason, "message": message}}
                }]
            }
        })
    }

    const SECRET_CACHE_SYNC_TIMEOUT: &str =
        "failed to sync secret cache: timed out waiting for the condition";
    const CONFIGMAP_CACHE_SYNC_TIMEOUT: &str =
        "failed to sync configmap cache: timed out waiting for the condition";

    #[test]
    fn connector_rollout_transient_config_error_then_ready() {
        for message in [SECRET_CACHE_SYNC_TIMEOUT, CONFIGMAP_CACHE_SYNC_TIMEOUT] {
            assert_eq!(
                observe_rollout(
                    &deploy_status(1, 0, 0),
                    &[pod_waiting_message(
                        "mcp-other-abc",
                        "CreateContainerConfigError",
                        message
                    )],
                    None,
                ),
                RolloutObservation::Pending,
                "{message}"
            );
        }
        let events = format!("Warning Failed: {SECRET_CACHE_SYNC_TIMEOUT}");
        assert_eq!(
            settle_config_error(
                RolloutObservation::Failed {
                    reason: "CreateContainerConfigError",
                    pod: Some("mcp-other-abc".into()),
                },
                "",
                Some(&events),
            ),
            RolloutObservation::Pending
        );
        assert_eq!(
            observe_rollout(&deploy_status(1, 1, 1), &[], None),
            RolloutObservation::Ready
        );
    }

    #[test]
    fn connector_rollout_mixed_events_surface_permanent_failure() {
        let scheduled = "Normal Scheduled: Successfully assigned curie/mcp-other-abc to node";
        let timeout_only = format!("{scheduled}\nWarning Failed: {SECRET_CACHE_SYNC_TIMEOUT}");
        let failed = RolloutObservation::Failed {
            reason: "CreateContainerConfigError",
            pod: Some("mcp-other-abc".into()),
        };
        assert_eq!(
            settle_config_error(failed.clone(), "", Some(&timeout_only)),
            RolloutObservation::Pending
        );
        for permanent in [
            "secret \"curie-other\" not found",
            "configmap \"curie-other\" not found",
            "couldn't find key TOKEN in Secret curie/curie-other",
            "container has runAsNonRoot and image will run as root",
        ] {
            let events = format!(
                "{scheduled}\nWarning Failed: {SECRET_CACHE_SYNC_TIMEOUT}\nWarning Failed: {permanent}"
            );
            assert_eq!(
                settle_config_error(failed.clone(), "", Some(&events)),
                failed,
                "{permanent}"
            );
            let err = rollout_failure(
                "other",
                "curie",
                "curie-mcp-other",
                "CreateContainerConfigError",
                None,
                Some(&events),
            );
            let text = format!("{err:#}");
            assert!(
                text.contains(permanent),
                "permanent diagnostic missing from {text}"
            );
        }
    }

    #[test]
    fn connector_rollout_persistent_config_error_fails() {
        let missing_key = "couldn't find key TOKEN in Secret curie/curie-other";
        let observation = observe_rollout(
            &deploy_status(1, 0, 0),
            &[pod_waiting_message(
                "mcp-other-abc",
                "CreateContainerConfigError",
                missing_key,
            )],
            None,
        );
        assert_eq!(
            observation,
            RolloutObservation::Failed {
                reason: "CreateContainerConfigError",
                pod: Some("mcp-other-abc".into()),
            }
        );
        assert_eq!(
            settle_config_error(
                observation.clone(),
                missing_key,
                Some("Warning Failed: couldn't find key TOKEN in Secret curie/curie-other"),
            ),
            observation
        );
        let mixed = format!("Warning Failed: {SECRET_CACHE_SYNC_TIMEOUT}\nWarning Failed: secret \"curie-other\" not found");
        assert_eq!(
            settle_config_error(
                RolloutObservation::Failed {
                    reason: "CreateContainerConfigError",
                    pod: Some("mcp-other-abc".into()),
                },
                "",
                Some(&mixed),
            ),
            RolloutObservation::Failed {
                reason: "CreateContainerConfigError",
                pod: Some("mcp-other-abc".into()),
            }
        );
    }

    #[test]
    fn connector_rollout_other_terminal_reasons_unchanged() {
        for reason in [
            "CrashLoopBackOff",
            "CreateContainerError",
            "ImagePullBackOff",
            "OOMKilled",
        ] {
            assert_eq!(
                observe_rollout(
                    &deploy_status(1, 0, 0),
                    &[pod_waiting_message(
                        "mcp-other-abc",
                        reason,
                        SECRET_CACHE_SYNC_TIMEOUT
                    )],
                    None,
                ),
                RolloutObservation::Failed {
                    reason,
                    pod: Some("mcp-other-abc".into()),
                },
                "{reason}"
            );
        }
    }

    #[test]
    fn crashloop_is_terminal() {
        assert_eq!(
            observe_rollout(
                &deploy_status(1, 0, 0),
                &[pod_waiting("mcp-github-abc", "CrashLoopBackOff")],
                None,
            ),
            RolloutObservation::Failed {
                reason: "CrashLoopBackOff",
                pod: Some("mcp-github-abc".into()),
            }
        );
    }

    #[test]
    fn image_pull_failure_is_terminal() {
        for reason in ["ImagePullBackOff", "ErrImagePull", "InvalidImageName"] {
            assert_eq!(
                observe_rollout(
                    &deploy_status(1, 0, 0),
                    &[pod_waiting("mcp-github-xyz", reason)],
                    None,
                ),
                RolloutObservation::Failed {
                    reason,
                    pod: Some("mcp-github-xyz".into()),
                },
                "{reason}"
            );
        }
    }

    #[test]
    fn rollout_failure_names_the_connector_and_recovery_command() {
        let err = rollout_failure(
            "github",
            "curie",
            "curie-acme-bot-mcp-github",
            "CrashLoopBackOff",
            Some("Error: unknown command \"http\" for \"server\""),
            None,
        );
        let text = format!("{err:#}");
        assert!(text.contains("connector github"), "{text}");
        let (class, fix) = crate::exit::classify(&err);
        assert_eq!(class, crate::exit::ExitClass::Failure);
        let fix = fix.expect("recovery command");
        assert!(
            fix.contains("kubectl -n curie logs deploy/curie-acme-bot-mcp-github --tail=50"),
            "{fix}"
        );
    }

    #[test]
    fn last_log_redacts_secrets_and_json_fields() {
        let mut secrets = BTreeMap::new();
        secrets.insert("TOKEN".into(), "gho_this_is_not_a_real_token".into());
        let redacted = redact_last_log(
            "Authorization: Bearer gho_this_is_not_a_real_token\n{\"token\":\"sensitive-value\"}",
            &secrets,
        );
        assert!(
            !redacted.contains("gho_this_is_not_a_real_token"),
            "{redacted}"
        );
        assert!(!redacted.contains("sensitive-value"), "{redacted}");
    }

    #[test]
    fn rollout_wait_uses_the_comms_deadline() {
        let args = rollout_status_args("curie", "dep", CONNECTOR_ROLLOUT_DEADLINE);
        assert!(args.iter().any(|a| a == "--timeout=120s"), "{args:?}");
    }

    fn with_isolated_store<T>(body: impl FnOnce() -> T) -> T {
        let _lock = crate::PROCESS_ENV_LOCK.blocking_lock();
        let dir = tempfile::tempdir().unwrap();
        let previous = std::env::var_os("CURIE_CONFIG_DIR");
        std::env::set_var("CURIE_CONFIG_DIR", dir.path());
        let result = body();
        match previous {
            Some(value) => std::env::set_var("CURIE_CONFIG_DIR", value),
            None => std::env::remove_var("CURIE_CONFIG_DIR"),
        }
        result
    }

    #[test]
    fn prepare_writes_the_matching_cluster_secret_and_refuses_the_other() {
        with_isolated_store(|| {
            let a = SecretScope {
                cluster_identity: "ca:a".into(),
                release: "curie".into(),
                namespace: "curie-test".into(),
            };
            let b = SecretScope {
                cluster_identity: "ca:b".into(),
                release: "curie".into(),
                namespace: "curie".into(),
            };
            crate::secrets::save_scoped_value("K8S_WRITE_KUBECONFIG", &a, "token-a", None).unwrap();
            let prepared = prepare(
                &[],
                &BTreeMap::new(),
                "acme-bot-connector-secrets",
                &["K8S_WRITE_KUBECONFIG".to_string()],
                &a,
                "acme-bot",
                &BTreeMap::new(),
            )
            .unwrap();
            let intent = prepared.write_intent().unwrap();
            assert!(intent.contains("K8S_WRITE_KUBECONFIG"));
            assert!(!intent.contains("token-a"));
            assert_eq!(
                prepared.source_lines(),
                vec!["K8S_WRITE_KUBECONFIG: scoped stored secret (version 1)".to_string()]
            );
            let err = prepare(
                &[],
                &BTreeMap::new(),
                "acme-bot-connector-secrets",
                &["K8S_WRITE_KUBECONFIG".to_string()],
                &b,
                "acme-bot",
                &BTreeMap::new(),
            )
            .unwrap_err()
            .to_string();
            assert!(err.contains("refusing to inject"));
            assert!(!err.contains("token-a"));
        });
    }

    fn sandbox_templates(per_agent: Option<Value>) -> Value {
        let mut items = vec![json!({
            "apiVersion": "extensions.agents.x-k8s.io/v1beta1",
            "kind": "SandboxTemplate",
            "metadata": {
                "name": "curie-runner",
                "labels": {
                    "app.kubernetes.io/instance": "curie",
                    "app.kubernetes.io/managed-by": "Helm"
                },
                "annotations": { "meta.helm.sh/release-name": "curie" }
            },
            "spec": { "podTemplate": { "spec": { "containers": [{ "name": "runner" }] } } }
        })];
        items.extend(per_agent);
        json!({ "items": items })
    }

    #[test]
    fn helm_owned_agent_template_is_not_recloned() {
        let listed = sandbox_templates(Some(json!({
            "kind": "SandboxTemplate",
            "metadata": {
                "name": "curie-agent-acme-bot-runner",
                "labels": { "app.kubernetes.io/managed-by": "Helm" },
                "annotations": { "meta.helm.sh/release-name": "curie" }
            },
            "spec": { "podTemplate": { "spec": { "containers": [{
                "name": "runner",
                "env": [{ "name": "MANAGER_MCP_TOKEN" }]
            }] } } }
        })));
        match plan_owning_agent_pool(&listed, "curie", "acme-bot").unwrap() {
            OwningAgentPoolPlan::HelmOwned {
                template_name,
                release,
            } => {
                assert_eq!(template_name, "curie-agent-acme-bot-runner");
                assert_eq!(release, "curie");
            }
            other => panic!("a Helm-owned template must be left alone, got {other:?}"),
        }
    }

    #[test]
    fn missing_agent_template_is_cloned_from_the_generic_one() {
        let listed = sandbox_templates(None);
        match plan_owning_agent_pool(&listed, "curie", "acme-bot").unwrap() {
            OwningAgentPoolPlan::Clone {
                prefix,
                template_name,
                pool_name,
                template,
            } => {
                assert_eq!(prefix, "curie");
                assert_eq!(template_name, "curie-agent-acme-bot-runner");
                assert_eq!(pool_name, "curie-agent-acme-bot-runner-pool");
                assert_eq!(
                    object_name_of(&template),
                    Some("curie-agent-acme-bot-runner")
                );
                assert_eq!(
                    template.pointer("/metadata/labels/app.kubernetes.io~1managed-by"),
                    Some(&json!("curie-cli"))
                );
                assert!(template.pointer("/metadata/annotations").is_none());
                assert_eq!(
                    template.pointer("/spec/podTemplate/metadata/labels/curietech.ai~1agent"),
                    Some(&json!("acme-bot"))
                );
            }
            other => panic!("a missing template must be cloned, got {other:?}"),
        }
    }

    #[test]
    fn cli_cloned_agent_template_is_refreshed() {
        // Older clones copied `managed-by: Helm` from the generic template but
        // never carry Helm's release annotation.
        let listed = sandbox_templates(Some(json!({
            "kind": "SandboxTemplate",
            "metadata": {
                "name": "curie-agent-acme-bot-runner",
                "labels": { "app.kubernetes.io/managed-by": "Helm" }
            },
            "spec": {}
        })));
        assert!(matches!(
            plan_owning_agent_pool(&listed, "curie", "acme-bot").unwrap(),
            OwningAgentPoolPlan::Clone { .. }
        ));
    }

    #[test]
    fn worker_reconciler_detection_checks_env_and_replicas() {
        assert!(!worker_deployment_has_connector_reconciler(
            &json!({"items": []})
        ));
        assert!(!worker_deployment_has_connector_reconciler(&json!({
            "items": [{
                "spec": {
                    "replicas": 1,
                    "template": {"spec": {"containers": [{"name": "worker", "env": [{"name": "CURIE_NAMESPACE", "value": "curie"}]}]}}
                }
            }]
        })));
        assert!(!worker_deployment_has_connector_reconciler(&json!({
            "items": [{
                "spec": {
                    "replicas": 0,
                    "template": {"spec": {"containers": [{"name": "worker", "env": [{"name": "CURIE_CONNECTOR_RECONCILE_INTERVAL_S", "value": "60"}]}]}}
                }
            }]
        })));
        assert!(!worker_deployment_has_connector_reconciler(&json!({
            "items": [{
                "spec": {
                    "replicas": 1,
                    "template": {"spec": {"containers": [{"name": "worker", "env": [{"name": "CURIE_CONNECTOR_RECONCILE_INTERVAL_S", "value": ""}]}]}}
                }
            }]
        })));
        assert!(worker_deployment_has_connector_reconciler(&json!({
            "items": [{
                "spec": {
                    "replicas": 1,
                    "template": {"spec": {"containers": [{"name": "worker", "env": [{"name": "CURIE_CONNECTOR_RECONCILE_INTERVAL_S", "value": "60"}]}]}}
                }
            }]
        })));
    }

    #[test]
    fn with_proxy_identities_preserves_secret_from_prune() {
        let scope = SecretScope {
            cluster_identity: "cluster-a".into(),
            release: "curie".into(),
            namespace: "curie".into(),
        };
        let proxy_id = crate::api::ConnectorProxyIdentitySpec {
            connector: "billing".into(),
            registration_id: "00000000-0000-0000-0000-000000000099".into(),
            tenant_id: "00000000-0000-0000-0000-000000000001".into(),
            audience: "urn:curie:connector:t:c".into(),
            issuer: "urn:curie:installation:test".into(),
            exchange_audience: "urn:curie:installation:test:connector-proof-exchange".into(),
            secret_name: "curie-acme-bot-mcp-billing-proxy-identity".into(),
            labels: BTreeMap::new(),
            key_generation: 1,
            registered_public_key: None,
            peer_credential_secret_name: None,
            registered_peer_credential_sha256: None,
        };
        let prepared = prepare(
            &[],
            &BTreeMap::new(),
            "",
            &[],
            &scope,
            "acme-bot",
            &BTreeMap::new(),
        )
        .expect("prepare")
        .with_proxy_identities(&[proxy_id.clone(), proxy_id]);
        assert_eq!(
            prepared.keep,
            vec!["curie-acme-bot-mcp-billing-proxy-identity".to_string()]
        );
    }

    #[test]
    fn with_proxy_identities_preserves_peer_credential_secret_from_prune() {
        let scope = SecretScope {
            cluster_identity: "cluster-a".into(),
            release: "curie".into(),
            namespace: "curie".into(),
        };
        let proxy_id = crate::api::ConnectorProxyIdentitySpec {
            connector: "billing".into(),
            secret_name: "curie-acme-bot-mcp-billing-proxy-identity".into(),
            key_generation: 1,
            peer_credential_secret_name: Some("curie-acme-bot-mcp-billing-peer-credential".into()),
            registered_peer_credential_sha256: None,
            ..Default::default()
        };
        let prepared = prepare(
            &[],
            &BTreeMap::new(),
            "",
            &[],
            &scope,
            "acme-bot",
            &BTreeMap::new(),
        )
        .expect("prepare")
        .with_proxy_identities(&[proxy_id.clone(), proxy_id]);
        assert_eq!(
            prepared.keep,
            vec![
                "curie-acme-bot-mcp-billing-proxy-identity".to_string(),
                "curie-acme-bot-mcp-billing-peer-credential".to_string(),
            ]
        );
    }
}

// --------------------------------------------------------------------------- #
// Execution
// --------------------------------------------------------------------------- #

/// Run a kubectl argv, optionally writing `stdin` to it, capturing output.
///
/// Separate from `ops::run_capture` because that has no stdin channel, and
/// stdin is the whole point here: the applied document carries credentials, so
/// it must not become a `-f <file>` on disk or a `--from-literal` in argv.
async fn run(argv: &[String], stdin: Option<&str>) -> Result<(bool, String, String)> {
    use tokio::io::AsyncWriteExt;
    let (program, args) = argv.split_first().context("empty command")?;
    let mut cmd = tokio::process::Command::new(program);
    cmd.args(args)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .stdin(if stdin.is_some() {
            std::process::Stdio::piped()
        } else {
            std::process::Stdio::null()
        });
    let mut child = cmd
        .spawn()
        .map_err(|error| crate::ops::command_io_error(program, error))?;
    if let Some(doc) = stdin {
        let mut pipe = child.stdin.take().context("stdin pipe missing")?;
        pipe.write_all(doc.as_bytes()).await?;
        pipe.shutdown().await?;
    }
    let out = child.wait_with_output().await?;
    Ok((
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).to_string(),
        String::from_utf8_lossy(&out.stderr).to_string(),
    ))
}

/// What a connector sync did, for the deploy summary.
#[derive(Debug, Default)]
pub struct ConnectorSync {
    pub applied: Vec<String>,
    pub urls: BTreeMap<String, String>,
    /// Connector secret keys this deploy wrote. Names only, never values.
    pub written_keys: Vec<String>,
    /// Live Secret keys this deploy is replacing. Names only, never values.
    pub replaced_keys: Vec<String>,
    /// Hosted Deployments with no matching mcp_entry URL (#2352).
    ///
    /// Declaration-layer only: not rollout readiness (#2350) and not MCP
    /// capability discovery (#2519). Empty means every hosted connector was
    /// declared mounted.
    pub hosted_unmounted: Vec<String>,
}

/// Discover the release's rendered app name (the chart's nameOverride).
pub async fn discover_app_name(target: &ClusterTarget) -> Result<String> {
    let (ok, out, err) = run(
        &target.args(&app_name_args(
            &target.scope.namespace,
            &target.scope.release,
        )),
        None,
    )
    .await?;
    let name = out.trim();
    if !ok || name.is_empty() {
        anyhow::bail!(
            "could not read the app name for release {} in namespace {}: no \
             Deployment carries app.kubernetes.io/instance={}. Connectors need it to \
             target the sandbox pods Rail 1 denies by default. Confirm the release is installed \
             with `curie cluster status`.{}",
            target.scope.release,
            target.scope.namespace,
            target.scope.release,
            if err.trim().is_empty() {
                String::new()
            } else {
                format!(" kubectl said: {}", err.trim())
            }
        );
    }
    Ok(name.to_string())
}

/// Resolve each declared credential against the cluster target.
///
/// A matching scoped store entry is required once anything is stored under that
/// name. Process environment is a first-run fallback only when the store has no
/// entry at all, and the source is returned so deploy can say so without printing
/// the value. Fails naming every gap at once rather than one per run.
fn resolve_secret_values(
    keys: &[String],
    target: &SecretScope,
    overrides: &BTreeMap<String, String>,
) -> Result<(BTreeMap<String, String>, BTreeMap<String, String>)> {
    let mut values = BTreeMap::new();
    let mut sources = BTreeMap::new();
    let mut missing = Vec::new();
    for k in keys {
        if let Some(value) = overrides.get(k) {
            if value.is_empty() {
                missing.push(k.clone());
            } else {
                sources.insert(k.clone(), "explicit deploy input".to_string());
                values.insert(k.clone(), value.clone());
            }
            continue;
        }
        match crate::secrets::resolve_cluster_secret(k, target)? {
            Some(resolved) => {
                sources.insert(k.clone(), resolved.source_label());
                values.insert(k.clone(), resolved.value);
            }
            None => missing.push(k.clone()),
        }
    }
    if !missing.is_empty() {
        return Err(crate::exit::usage(format!(
            "connectors.yaml declares secret(s) with no value available for {}: {}. Export each in \
             the environment, or store it for this target with `curie secrets set <NAME> \
             --from-env <NAME> --cluster-identity {} --release {} --namespace {}`.",
            target.describe(),
            missing.join(", "),
            target.cluster_identity,
            target.release,
            target.namespace
        )));
    }
    Ok((values, sources))
}

/// An agent's fully resolved connector synchronization plan.
#[derive(Debug)]
pub struct PreparedConnectorSync {
    namespace: String,
    agent_name: String,
    keep: Vec<String>,
    apply_document: Option<String>,
    workloads: Vec<ConnectorWorkload>,
    result: ConnectorSync,
    secret_name: Option<String>,
    secret_keys: Vec<String>,
    /// The connector-owned secret VALUES as resolved for THIS cluster scope
    /// (#1913). Retained so `cluster deploy` binds the sandbox with the very
    /// same credential the connector pod receives rather than re-resolving the
    /// name from the environment or unscoped host storage, which can differ.
    /// Private: nothing outside this module may take ownership of a value.
    secret_values: BTreeMap<String, String>,
    secret_sources: BTreeMap<String, String>,
    proxy_identities: Vec<crate::api::ConnectorProxyIdentitySpec>,
    target: SecretScope,
    bound_target: Option<ClusterTarget>,
}

impl PreparedConnectorSync {
    /// Attach proof-required connector proxy identities rendered by the API (ADR 0297).
    ///
    /// Preserves each active `<obj>-proxy-identity` Secret from CLI pruning and
    /// records the required identities so [`sync`] refuses the deploy up front
    /// before `kubectl apply` if neither the Secret nor the in-cluster
    /// reconciler is available to provision it.
    pub fn with_proxy_identities(
        mut self,
        proxy_identities: &[crate::api::ConnectorProxyIdentitySpec],
    ) -> Self {
        for proxy_id in proxy_identities {
            let reconciled = std::iter::once(&proxy_id.secret_name)
                .chain(proxy_id.peer_credential_secret_name.as_ref());
            for name in reconciled {
                if !self.keep.contains(name) {
                    self.keep.push(name.clone());
                }
            }
        }
        self.proxy_identities = proxy_identities.to_vec();
        self
    }

    pub fn bind_target(mut self, target: ClusterTarget) -> Result<Self> {
        if self.target != target.scope {
            anyhow::bail!("prepared connector scope does not match captured Kubernetes target");
        }
        self.bound_target = Some(target);
        Ok(self)
    }

    /// The connector-owned secrets, keyed by NAME, with the cluster-scoped
    /// value already resolved for the deploy's target. Read by `cluster deploy`
    /// to bind those names into the agent sandbox (#2503) with the scoped value
    /// -- one cluster, one credential (#1913) -- instead of resolving the name
    /// a second time from a possibly stale environment.
    pub fn owned_secret_values(&self) -> &BTreeMap<String, String> {
        &self.secret_values
    }

    pub fn write_intent(&self) -> Option<String> {
        let secret_name = self.secret_name.as_deref()?;
        Some(write_intent_line(
            secret_name,
            &self.secret_keys,
            &self.target,
        ))
    }

    pub fn source_lines(&self) -> Vec<String> {
        self.secret_sources
            .iter()
            .map(|(key, source)| format!("{key}: {source}"))
            .collect()
    }

    /// Hosted connectors with no matching mcp_entry, recorded at prepare.
    pub fn hosted_unmounted(&self) -> &[String] {
        &self.result.hosted_unmounted
    }
}

/// Discover the current kubeconfig's cluster identity.
pub async fn discover_cluster_identity() -> Result<String> {
    let (ok, out, err) = run(&kubeconfig_view_args(), None).await?;
    if !ok {
        anyhow::bail!(
            "could not read the current kubeconfig cluster identity: {}",
            err.trim()
        );
    }
    let view: Value = serde_json::from_str(&out)
        .context("parsing `kubectl config view --minify --raw -o json`")?;
    cluster_identity_from_kubeconfig_view(&view)
}

/// Snapshot the selected kubeconfig at prepare time. The private temporary file
/// lives exactly as long as the connector plan that consumes it.
pub async fn bind_current_cluster(namespace: &str, release: &str) -> Result<ClusterTarget> {
    let (ok, out, err) = run(&kubeconfig_view_args(), None).await?;
    if !ok {
        anyhow::bail!("could not capture the current kubeconfig: {}", err.trim());
    }
    let view: Value = serde_json::from_str(&out)
        .context("parsing `kubectl config view --minify --raw -o json`")?;
    let cluster_identity = cluster_identity_from_kubeconfig_view(&view)?;
    let mut kubeconfig = tempfile::NamedTempFile::new()
        .context("creating private kubeconfig snapshot for connector deploy")?;
    kubeconfig.write_all(out.as_bytes())?;
    kubeconfig.flush()?;
    Ok(ClusterTarget {
        scope: SecretScope {
            cluster_identity,
            release: release.into(),
            namespace: namespace.into(),
        },
        kubeconfig: Arc::new(kubeconfig),
    })
}

/// Resolve and render an agent's connector objects without writing to kubectl.
pub fn prepare(
    manifests: &[Value],
    mcp_entries: &BTreeMap<String, Value>,
    owned_secret_name: &str,
    owned_secret_keys: &[String],
    target: &SecretScope,
    agent_name: &str,
    secret_overrides: &std::collections::BTreeMap<String, String>,
) -> Result<PreparedConnectorSync> {
    let mut objects = Vec::new();
    let mut secret_name = None;
    let mut secret_keys = Vec::new();
    let mut secret_values = BTreeMap::new();
    let mut secret_sources = BTreeMap::new();

    if let Some((name, keys)) = owned_secret(owned_secret_name, owned_secret_keys) {
        let (values, sources) = resolve_secret_values(&keys, target, secret_overrides)?;
        objects.push(render_secret(&name, &target.namespace, &values));
        secret_name = Some(name);
        secret_keys = keys;
        secret_values = values;
        secret_sources = sources;
    }
    objects.extend_from_slice(manifests);
    if let Some(name) = secret_name.clone() {
        stamp_secret_digests(&mut objects, &name, &secret_values);
    }

    let mut result = ConnectorSync {
        written_keys: secret_keys.clone(),
        hosted_unmounted: hosted_unmounted_connectors(
            manifests,
            mcp_entries,
            &target.release,
            agent_name,
        ),
        ..Default::default()
    };
    for (name, entry) in mcp_entries {
        if let Some(url) = entry.get("url").and_then(|u| u.as_str()) {
            result.urls.insert(name.clone(), url.to_string());
        }
    }

    let labelled = label_objects(&objects, agent_name);
    let keep = object_names(&labelled);
    let workloads = connector_workloads(manifests, mcp_entries);
    let apply_document = if labelled.is_empty() {
        None
    } else {
        Some(as_list_document(&labelled)?)
    };

    Ok(PreparedConnectorSync {
        namespace: target.namespace.clone(),
        agent_name: agent_name.to_string(),
        keep,
        apply_document,
        workloads,
        result,
        secret_name,
        secret_keys,
        secret_values,
        secret_sources,
        proxy_identities: Vec::new(),
        target: target.clone(),
        bound_target: None,
    })
}

pub(crate) const SANDBOX_TEMPLATE_KIND: &str = "sandboxtemplates.extensions.agents.x-k8s.io";
const SANDBOX_POOL_KIND: &str = "sandboxwarmpools.extensions.agents.x-k8s.io";

fn kubectl_get_args(namespace: &str, kind: &str, name: Option<&str>) -> Vec<String> {
    let mut argv = vec![
        "kubectl".into(),
        "-n".into(),
        namespace.into(),
        "get".into(),
        kind.into(),
    ];
    if let Some(name) = name {
        argv.push(name.into());
    }
    argv.extend(["-o".into(), "json".into()]);
    argv
}

fn object_name_of(value: &Value) -> Option<&str> {
    value.pointer("/metadata/name").and_then(Value::as_str)
}

/// The release-wide runner template: name ends in `-runner` and is not a
/// per-agent `{prefix}-agent-{agent}-runner` clone.
fn generic_runner_template(list: &Value, release: &str) -> Option<Value> {
    let items = list.get("items")?.as_array()?;
    let mut candidates: Vec<&Value> = items
        .iter()
        .filter(|item| match object_name_of(item) {
            Some(name) => name.ends_with("-runner") && !name.contains("-agent-"),
            None => false,
        })
        .collect();
    if candidates.is_empty() {
        return None;
    }
    let labeled: Vec<&Value> = candidates
        .iter()
        .copied()
        .filter(|item| {
            item.pointer("/metadata/labels")
                .and_then(|labels| labels.get("app.kubernetes.io/instance"))
                .and_then(Value::as_str)
                == Some(release)
        })
        .collect();
    if !labeled.is_empty() {
        candidates = labeled;
    }
    if candidates.len() == 1 {
        return Some(candidates[0].clone());
    }
    let expected = crate::ops::chart_fullname(release).resource("runner");
    candidates
        .into_iter()
        .find(|item| object_name_of(item) == Some(expected.as_str()))
        .cloned()
}

fn scrubbed_object(source: &Value, name: &str) -> Value {
    let mut metadata = serde_json::Map::new();
    metadata.insert("name".into(), Value::String(name.to_string()));
    if let Some(labels) = source.pointer("/metadata/labels").cloned() {
        metadata.insert("labels".into(), labels);
    }
    serde_json::json!({
        "apiVersion": source.get("apiVersion").cloned().unwrap_or_else(|| {
            serde_json::json!("extensions.agents.x-k8s.io/v1beta1")
        }),
        "kind": source
            .get("kind")
            .cloned()
            .unwrap_or_else(|| serde_json::json!("SandboxTemplate")),
        "metadata": metadata,
        "spec": source
            .get("spec")
            .cloned()
            .unwrap_or_else(|| serde_json::json!({})),
    })
}

fn set_pod_agent_label(template: &mut Value, agent: &str) {
    let Some(spec) = template.get_mut("spec").and_then(Value::as_object_mut) else {
        return;
    };
    let pod = spec
        .entry("podTemplate")
        .or_insert_with(|| serde_json::json!({}));
    let Some(pod) = pod.as_object_mut() else {
        return;
    };
    let metadata = pod
        .entry("metadata")
        .or_insert_with(|| serde_json::json!({}));
    let Some(metadata) = metadata.as_object_mut() else {
        return;
    };
    let labels = metadata
        .entry("labels")
        .or_insert_with(|| serde_json::json!({}));
    if let Some(labels) = labels.as_object_mut() {
        labels.insert(
            "curietech.ai/agent".into(),
            Value::String(agent.to_string()),
        );
    }
}

async fn read_kubectl_json(target: &ClusterTarget, argv: &[String]) -> Result<Value> {
    let (ok, out, err) = run(&target.args(argv), None).await?;
    if !ok {
        anyhow::bail!("{}", err.trim());
    }
    serde_json::from_str(&out).context("parsing kubectl json")
}

/// The Helm release that owns `object`, from Helm's own release annotation.
///
/// The `app.kubernetes.io/managed-by: Helm` label is not enough on its own:
/// older CLI clones copied it from the generic template they were cloned from.
/// Helm writes the release annotation on everything it installs, and a clone
/// never carries annotations, so the annotation is what tells the two apart.
fn helm_release_owner(object: &Value) -> Option<&str> {
    object
        .pointer("/metadata/annotations/meta.helm.sh~1release-name")
        .and_then(Value::as_str)
        .filter(|release| !release.is_empty())
}

/// What `ensure_owning_agent_pool` should do for one agent.
#[derive(Debug)]
enum OwningAgentPoolPlan {
    /// The chart already renders this agent's template (for example from
    /// `agentSandbox.connectorSecrets.<agent>`). Re-applying a generic clone
    /// over it would drop the env the chart added, so it is left alone.
    HelmOwned {
        template_name: String,
        release: String,
    },
    /// No per-agent template exists, or the one that exists is a CLI clone.
    Clone {
        prefix: String,
        template_name: String,
        pool_name: String,
        template: Value,
    },
}

fn plan_owning_agent_pool(
    listed: &Value,
    release: &str,
    agent: &str,
) -> Result<OwningAgentPoolPlan> {
    let Some(generic) = generic_runner_template(listed, release) else {
        anyhow::bail!("no generic SandboxTemplate ending in -runner was found");
    };
    let Some(generic_name) = object_name_of(&generic).map(str::to_string) else {
        anyhow::bail!("the generic SandboxTemplate has no name");
    };
    let Some(prefix) = generic_name.strip_suffix("-runner") else {
        anyhow::bail!("SandboxTemplate {generic_name} has no -runner suffix");
    };
    let template_name = format!("{prefix}-agent-{agent}-runner");
    let existing = listed
        .get("items")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .find(|item| object_name_of(item) == Some(template_name.as_str()));
    if let Some(owner) = existing.and_then(helm_release_owner) {
        return Ok(OwningAgentPoolPlan::HelmOwned {
            template_name,
            release: owner.to_string(),
        });
    }
    let pool_name = format!("{prefix}-agent-{agent}-runner-pool");
    let mut template = scrubbed_object(&generic, &template_name);
    if let Some(kind) = template.get_mut("kind") {
        *kind = Value::String("SandboxTemplate".into());
    }
    mark_cli_managed(&mut template);
    set_pod_agent_label(&mut template, agent);
    Ok(OwningAgentPoolPlan::Clone {
        prefix: prefix.to_string(),
        template_name,
        pool_name,
        template,
    })
}

/// Replace the `managed-by: Helm` label a clone inherits from the generic
/// object, so the clone does not claim an owner it does not have.
fn mark_cli_managed(object: &mut Value) {
    let Some(metadata) = object.get_mut("metadata").and_then(Value::as_object_mut) else {
        return;
    };
    let labels = metadata
        .entry("labels")
        .or_insert_with(|| serde_json::json!({}));
    if let Some(labels) = labels.as_object_mut() {
        labels.insert(
            "app.kubernetes.io/managed-by".into(),
            Value::String("curie-cli".into()),
        );
    }
}

/// The deployed agent could not be recorded for runner admission. [`sync`]
/// fails on this where it only warns about a pool it could not clone:
/// admission refuses every sandbox of an agent it has no record of.
#[derive(Debug)]
struct AdmissionRegistrationError(String);

impl std::fmt::Display for AdmissionRegistrationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for AdmissionRegistrationError {}

/// Record `agent`, and the Secret keys in `refs`, for runner admission.
async fn register_owning_agent(
    target: &ClusterTarget,
    namespace: &str,
    prefix: &str,
    agent: &str,
    refs: &BTreeSet<String>,
) -> Result<()> {
    let args =
        crate::ops::runner_templates::admission_registration_args(namespace, prefix, agent, refs);
    let failure = match run(&target.args(&args), None).await {
        Ok((true, ..)) => return Ok(()),
        Ok((false, _, err)) => err.trim().to_string(),
        Err(error) => format!("{error:#}"),
    };
    Err(AdmissionRegistrationError(format!(
        "registering the owning-agent sandbox pool for admission failed ({}): {failure}",
        crate::ops::runner_templates::admission_registration_hint(namespace),
    ))
    .into())
}

/// Clone the generic SandboxTemplate and SandboxWarmPool for one agent.
///
/// Names follow `agent_warm_pool_name`: `{prefix}-agent-{agent}-runner` and
/// `{prefix}-agent-{agent}-runner-pool`. The template pod label
/// `curietech.ai/agent` is what connector ingress selects. A per-agent
/// template the Helm release already renders is left alone, along with its
/// pool. A missing generic template is an error the caller logs; connector
/// objects already applied stay applied. The agent is registered for runner
/// admission before the clone is applied, and a registration that fails is an
/// [`AdmissionRegistrationError`] the caller must not log and continue past.
async fn ensure_owning_agent_pool(
    target: &ClusterTarget,
    namespace: &str,
    release: &str,
    agent: &str,
) -> Result<()> {
    let listed = read_kubectl_json(
        target,
        &kubectl_get_args(namespace, SANDBOX_TEMPLATE_KIND, None),
    )
    .await
    .context("reading SandboxTemplates")?;
    let (prefix, template_name, pool_name, template) = match plan_owning_agent_pool(
        &listed, release, agent,
    )? {
        OwningAgentPoolPlan::HelmOwned {
            template_name,
            release: owner,
        } => {
            let ui = crate::ui::ui();
            if owner == release {
                ui.note(&format!(
                    "connectors: sandbox pool for {agent} is owned by the Helm release; leaving it"
                ));
            } else {
                ui.warn(&format!(
                        "connectors: sandbox template {template_name} for {agent} is owned by Helm release {owner}, not {release}; leaving it"
                    ));
            }
            return Ok(());
        }
        OwningAgentPoolPlan::Clone {
            prefix,
            template_name,
            pool_name,
            template,
        } => (prefix, template_name, pool_name, template),
    };

    let generic_pool = format!("{prefix}-runner-pool");
    let pool = match read_kubectl_json(
        target,
        &kubectl_get_args(namespace, SANDBOX_POOL_KIND, Some(&generic_pool)),
    )
    .await
    {
        Ok(source) => {
            let mut pool = scrubbed_object(&source, &pool_name);
            if let Some(kind) = pool.get_mut("kind") {
                *kind = Value::String("SandboxWarmPool".into());
            }
            mark_cli_managed(&mut pool);
            if let Some(name) = pool.pointer_mut("/spec/sandboxTemplateRef/name") {
                *name = Value::String(template_name.clone());
            } else if let Some(spec) = pool.get_mut("spec").and_then(Value::as_object_mut) {
                spec.insert(
                    "sandboxTemplateRef".into(),
                    serde_json::json!({ "name": template_name }),
                );
            }
            pool
        }
        Err(error) => {
            crate::ui::ui().warn(&format!(
                "connectors: generic SandboxWarmPool {generic_pool} was not readable ({error:#}); cloning a pool with zero replicas"
            ));
            serde_json::json!({
                "apiVersion": "extensions.agents.x-k8s.io/v1beta1",
                "kind": "SandboxWarmPool",
                "metadata": {
                    "name": pool_name,
                    "labels": { "app.kubernetes.io/managed-by": "curie-cli" }
                },
                "spec": {
                    "replicas": 0,
                    "sandboxTemplateRef": { "name": template_name }
                }
            })
        }
    };
    let document = as_list_document(&[template, pool])?;
    // Registered before the apply, so admission never meets a pool whose
    // agent it has no record of. A template this agent already runs keeps the
    // keys it reads approved until the clone has replaced it.
    let live = listed
        .get("items")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .find(|item| object_name_of(item) == Some(template_name.as_str()))
        .map(crate::ops::runner_templates::template_secret_references)
        .unwrap_or_default();
    register_owning_agent(target, namespace, &prefix, agent, &live).await?;
    let (ok, _out, err) = run(&target.args(&apply_args(namespace)), Some(&document)).await?;
    if !ok {
        anyhow::bail!(
            "applying the owning-agent sandbox pool failed: {}",
            err.trim()
        );
    }
    // The clone reads only the Secret keys the chart template reads, so once
    // it is live the registration approves the agent label and no further key.
    if !live.is_empty() {
        register_owning_agent(target, namespace, &prefix, agent, &BTreeSet::new()).await?;
    }
    crate::ui::ui().note(&format!(
        "connectors: cloned sandbox pool {pool_name} for {agent}"
    ));
    Ok(())
}

fn worker_reconciler_deployment_args(namespace: &str, release: &str) -> Vec<String> {
    vec![
        "kubectl".into(),
        "-n".into(),
        namespace.into(),
        "get".into(),
        "deployment".into(),
        "-l".into(),
        format!("app.kubernetes.io/instance={release},app.kubernetes.io/component=worker"),
        "-o".into(),
        "json".into(),
    ]
}

fn worker_deployment_has_connector_reconciler(list: &Value) -> bool {
    let Some(items) = list.get("items").and_then(Value::as_array) else {
        return false;
    };
    items.iter().any(|dep| {
        let replicas = dep
            .pointer("/spec/replicas")
            .and_then(Value::as_i64)
            .unwrap_or(1);
        if replicas <= 0 {
            return false;
        }
        dep.pointer("/spec/template/spec/containers")
            .and_then(Value::as_array)
            .is_some_and(|containers| {
                containers.iter().any(|container| {
                    container
                        .get("env")
                        .and_then(Value::as_array)
                        .is_some_and(|env| {
                            env.iter().any(|entry| {
                                entry.get("name").and_then(Value::as_str)
                                    == Some("CURIE_CONNECTOR_RECONCILE_INTERVAL_S")
                                    && entry
                                        .get("value")
                                        .and_then(Value::as_str)
                                        .is_some_and(|v| !v.trim().is_empty())
                            })
                        })
                })
            })
    })
}

/// Verify every proof-required connector either already has its proxy identity
/// Secret provisioned and registered or runs on a release with
/// `worker.connectorReconciler.enabled=true` to provision it in-cluster.
///
/// Refuses up front before `kubectl apply` so a proof-required Deployment never
/// hangs silently in `ContainerCreating` waiting for a Secret nothing creates.
pub async fn verify_proxy_identities_ready(
    target: &ClusterTarget,
    proxy_identities: &[crate::api::ConnectorProxyIdentitySpec],
) -> Result<()> {
    if proxy_identities.is_empty() {
        return Ok(());
    }
    let namespace = &target.scope.namespace;
    let release = &target.scope.release;
    let mut missing = Vec::new();
    for proxy_id in proxy_identities {
        let secret_keys = inspect_secret_keys(target, namespace, &proxy_id.secret_name).await?;
        let provisioned =
            proxy_id.registered_public_key.is_some() && secret_keys.contains("identity.json");
        if !provisioned {
            missing.push(format!(
                "{} (Secret {})",
                proxy_id.connector, proxy_id.secret_name
            ));
        }
        // ADR 0297 hosted peer calls: the peer credential Secret is mounted
        // required, so a deploy without it leaves the pod unable to start.
        if let Some(peer_secret) = &proxy_id.peer_credential_secret_name {
            let peer_keys = inspect_secret_keys(target, namespace, peer_secret).await?;
            if proxy_id.registered_peer_credential_sha256.is_none()
                || !peer_keys.contains("credential")
            {
                missing.push(format!("{} (Secret {peer_secret})", proxy_id.connector));
            }
        }
    }
    if missing.is_empty() {
        return Ok(());
    }

    let (ok, out, err) = run(
        &target.args(&worker_reconciler_deployment_args(namespace, release)),
        None,
    )
    .await?;
    if ok {
        if let Ok(list) = serde_json::from_str::<Value>(&out) {
            if worker_deployment_has_connector_reconciler(&list) {
                return Ok(());
            }
        }
    }
    let probe_note = if !ok && !err.trim().is_empty() {
        format!(" (could not inspect worker Deployment: {})", err.trim())
    } else {
        String::new()
    };
    Err(crate::exit::usage(format!(
        "refusing to deploy proof-required connector(s) [{}]: proxy identity or peer credential \
         Secret(s) are not provisioned in namespace {namespace} and worker.connectorReconciler.enabled is not \
         enabled on release {release}{probe_note}. Enable the in-cluster reconciler with \
         `helm upgrade ... --set worker.connectorReconciler.enabled=true` so the worker \
         generates each connector's Ed25519 keypair locally and registers only its public key, \
         or pre-create each Secret with `identity.json` and register its `proxy_public_key` \
         before deploying.",
        missing.join(", ")
    )))
}

/// Apply a prepared connector plan, and prune what it no longer declares.
///
/// Called after the bundle is deployed, so the objects exist before the next
/// turn reaches for them.
pub async fn sync(prepared: PreparedConnectorSync) -> Result<ConnectorSync> {
    let ui = crate::ui::ui();
    let PreparedConnectorSync {
        namespace,
        agent_name,
        keep,
        apply_document,
        workloads,
        mut result,
        secret_name,
        secret_keys,
        secret_values,
        secret_sources,
        proxy_identities,
        target,
        bound_target,
    } = prepared;
    let bound_target = bound_target.context("connector sync has no captured Kubernetes target")?;
    verify_proxy_identities_ready(&bound_target, &proxy_identities).await?;

    if let Some(name) = secret_name.as_deref() {
        ui.note(&write_intent_line(name, &secret_keys, &target));
        for (key, source) in &secret_sources {
            ui.note(&format!("{key}: {source}"));
        }
        let existing = inspect_secret_keys(&bound_target, &namespace, name).await?;
        let replaced = keys_being_replaced(&existing, &secret_keys);
        if !replaced.is_empty() {
            ui.warn(&replacement_warning_line(name, &replaced));
        }
        result.replaced_keys = replaced;
    }

    if let Some(doc) = apply_document {
        bound_target.revalidate_ambient_binding().await?;
        let (ok, _out, err) = run(
            &bound_target.args(&connector_apply_args(&namespace)),
            Some(&doc),
        )
        .await?;
        if !ok {
            anyhow::bail!("applying connectors failed: {}", err.trim());
        }
        result.applied = keep.clone();
        ui.note(&format!(
            "connectors: applied {} object(s) for {agent_name}",
            keep.len()
        ));
    }

    // Hosted connectors are only reachable from pods labeled for this agent.
    // Clone the chart's generic sandbox onto that label unless the Helm release
    // already renders this agent's template; `ensure_owning_agent_pool` checks.
    // A pool that cannot be cloned is logged: the connector objects above are
    // already applied. An agent that cannot be registered for runner admission
    // fails the deploy, since every sandbox it asks for would be refused.
    if !workloads.is_empty() {
        if let Err(error) =
            ensure_owning_agent_pool(&bound_target, &namespace, &target.release, &agent_name).await
        {
            if error.is::<AdmissionRegistrationError>() {
                return Err(error);
            }
            ui.warn(&format!(
                "connectors: skipped the owning-agent sandbox pool for {agent_name}: {error:#}"
            ));
        }
    }

    // Runs even with nothing declared -- that is the case where a connector was
    // REMOVED, and the whole reason this is not a bare `kubectl apply`.
    bound_target.revalidate_ambient_binding().await?;
    let (ok, _out, err) = run(
        &bound_target.args(&prune_args(&namespace, &agent_name, &keep)),
        None,
    )
    .await?;
    if !ok {
        ui.warn(&format!(
            "connectors: pruning stale objects for {agent_name} failed: {}",
            err.trim()
        ));
    }
    wait_for_connector_rollouts(
        &bound_target,
        &namespace,
        &workloads,
        &secret_values,
        Instant::now() + CONNECTOR_ROLLOUT_DEADLINE,
    )
    .await?;
    Ok(result)
}
/// Render and reconcile the connectors declared by one deployed version.
///
/// The API owns rendering and the CLI owns applying under the operator's
/// kubectl identity. Callers must always state their locally owned secret
/// overrides explicitly, including the normal deploy path's empty map.
pub async fn sync_deployed_version(
    api_url: &str,
    api_key: &str,
    namespace: &str,
    release: &str,
    deployed: &crate::commands::DeployOutput,
    secret_overrides: &std::collections::BTreeMap<String, String>,
) -> Result<()> {
    let target = bind_current_cluster(namespace, release).await?;
    let app_name = discover_app_name(&target).await?;
    let client = crate::api::ApiClient::new(api_url, api_key)?;
    let rendered = client
        .version_connectors(
            &deployed.agent_id,
            &deployed.version_id,
            release,
            namespace,
            &app_name,
        )
        .await?;
    let prepared = prepare(
        &rendered.manifests,
        &rendered.mcp_entries,
        &rendered.owned_secret_name,
        &rendered.owned_secret_keys,
        &target.scope,
        &deployed.agent_name,
        secret_overrides,
    )?
    .with_proxy_identities(&rendered.proxy_identities)
    .bind_target(target)?;
    let synced = sync(prepared).await?;
    report_connector_sync(&synced);
    Ok(())
}

async fn inspect_secret_keys(
    target: &ClusterTarget,
    namespace: &str,
    name: &str,
) -> Result<BTreeSet<String>> {
    let (ok, out, err) = run(&target.args(&get_secret_args(namespace, name)), None).await?;
    if !ok {
        if err.contains("NotFound") || err.contains("not found") {
            return Ok(BTreeSet::new());
        }
        anyhow::bail!(
            "could not inspect existing connector Secret {name}: {}; refusing to overwrite it",
            err.trim()
        );
    }
    let obj = serde_json::from_str::<Value>(&out)
        .context("parsing existing connector Secret JSON; refusing to overwrite it")?;
    Ok(secret_key_names(&obj))
}
