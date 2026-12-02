//! Fix pin for #2350: reversing `cli/src/connectors.rs` must leave this file
//! compiling against the pre-wait `sync()`, then fail this test. That is why
//! it uses only `prepare`/`sync` (already on main) plus a fake kubectl, not the
//! new wait helpers.

use crate::support::executable as test_executable;

use curie::connectors::{bind_current_cluster, prepare, sync};
use curie::exit::{classify, ExitClass};
use serde_json::json;
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::Path;

fn prepend_path(dir: &Path) -> Option<OsString> {
    let previous = std::env::var_os("PATH");
    let mut paths = vec![dir.to_path_buf()];
    paths.extend(std::env::split_paths(&previous.clone().unwrap_or_default()));
    std::env::set_var("PATH", std::env::join_paths(paths).expect("PATH"));
    previous
}

fn restore_path(previous: Option<OsString>) {
    match previous {
        Some(value) => std::env::set_var("PATH", value),
        None => std::env::remove_var("PATH"),
    }
}

/// THE REGRESSION TEST for #2350. A crashlooping connector Deployment makes
/// `sync` nonzero and names the connector plus the recovery command.
#[tokio::test]
async fn crashloop_observation_fails_named_connector() {
    let _lock = crate::support::ENV_LOCK.lock().await;
    let bin = tempfile::tempdir().expect("bin");
    test_executable::install_in(
        bin.path(),
        "kubectl",
        r#"#!/bin/sh
case " $* " in
  *" config view "*)
    printf '%s\n' '{"clusters":[{"cluster":{"server":"https://cluster-a.example.com","certificate-authority-data":"Y2EtYQ=="}}]}'
    exit 0
    ;;
  *" apply -f - "*)
    cat >/dev/null
    exit 0
    ;;
  *" delete "*)
    exit 0
    ;;
  *" get secret "*)
    printf '%s\n' 'Error from server (NotFound): secrets "x" not found' >&2
    exit 1
    ;;
  *" get replicasets "*)
    printf '%s\n' '{"items":[{"metadata":{"annotations":{"deployment.kubernetes.io/revision":"1"},"labels":{"pod-template-hash":"abc"}}}]}'
    exit 0
    ;;
  *" get pods "*)
    printf '%s\n' '{"items":[{"metadata":{"name":"mcp-github-xyz","labels":{"pod-template-hash":"abc"}},"status":{"containerStatuses":[{"name":"server","state":{"waiting":{"reason":"CrashLoopBackOff"}}}]}}]}'
    exit 0
    ;;
  *" get deployment "*)
    printf '%s\n' '{"metadata":{"generation":1},"spec":{"replicas":1},"status":{"observedGeneration":1,"replicas":1,"updatedReplicas":1,"readyReplicas":0,"availableReplicas":0}}'
    exit 0
    ;;
esac
printf 'unexpected kubectl invocation: %s\n' "$*" >&2
exit 64
"#,
    );
    let previous = prepend_path(bin.path());
    let result = async {
        let target = bind_current_cluster("curie", "curie")
            .await
            .expect("bind cluster");
        let deployment = "curie-acme-bot-mcp-github";
        let manifests = vec![json!({
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {"name": deployment},
        })];
        let mut mcp = BTreeMap::new();
        mcp.insert(
            "github".into(),
            json!({"url": "http://curie-acme-bot-mcp-github.curie.svc.cluster.local:8000/mcp"}),
        );
        let prepared = prepare(
            &manifests,
            &mcp,
            "",
            &[],
            &target.scope,
            "acme-bot",
            &BTreeMap::new(),
        )
        .expect("prepare")
        .bind_target(target)
        .expect("bind");
        sync(prepared).await
    }
    .await;
    restore_path(previous);
    let err = result.expect_err("crashloop must make sync nonzero");
    let text = format!("{err:#}");
    assert!(text.contains("connector github"), "{text}");
    assert!(text.contains("CrashLoopBackOff"), "{text}");
    let (class, fix) = classify(&err);
    assert_eq!(class, ExitClass::Failure);
    let fix = fix.expect("recovery command");
    assert!(
        fix.contains("kubectl -n curie logs deploy/curie-acme-bot-mcp-github --tail=50"),
        "{fix}"
    );
    assert!(fix.contains("curie cluster deploy"), "{fix}");
}

fn sample_proxy_identity(
    registered_public_key: Option<&str>,
) -> curie::api::ConnectorProxyIdentitySpec {
    curie::api::ConnectorProxyIdentitySpec {
        connector: "billing".into(),
        registration_id: "00000000-0000-0000-0000-000000000099".into(),
        tenant_id: "00000000-0000-0000-0000-000000000001".into(),
        audience: "urn:curie:connector:00000000-0000-0000-0000-000000000001:00000000-0000-0000-0000-000000000099".into(),
        issuer: "urn:curie:installation:test".into(),
        exchange_audience: "urn:curie:installation:test:connector-proof-exchange".into(),
        secret_name: "curie-acme-bot-mcp-billing-proxy-identity".into(),
        labels: BTreeMap::new(),
        key_generation: 1,
        registered_public_key: registered_public_key.map(str::to_string),
        peer_credential_secret_name: None,
        registered_peer_credential_sha256: None,
    }
}

fn billing_manifests_and_mcp() -> (Vec<serde_json::Value>, BTreeMap<String, serde_json::Value>) {
    let manifests = vec![json!({
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "metadata": {"name": "curie-acme-bot-mcp-billing"},
    })];
    let mut mcp = BTreeMap::new();
    mcp.insert(
        "billing".into(),
        json!({"url": "http://curie-acme-bot-mcp-billing.curie.svc.cluster.local:8000/mcp"}),
    );
    (manifests, mcp)
}

#[tokio::test]
async fn proof_required_connector_refuses_when_reconciler_off_and_secret_missing() {
    let _lock = crate::support::ENV_LOCK.lock().await;
    let bin = tempfile::tempdir().expect("bin");
    test_executable::install_in(
        bin.path(),
        "kubectl",
        r#"#!/bin/sh
case " $* " in
  *" config view "*)
    printf '%s\n' '{"clusters":[{"cluster":{"server":"https://cluster-a.example.com","certificate-authority-data":"Y2EtYQ=="}}]}'
    exit 0
    ;;
  *" get secret "*)
    printf '%s\n' 'Error from server (NotFound): secrets "curie-acme-bot-mcp-billing-proxy-identity" not found' >&2
    exit 1
    ;;
  *" get deployment -l app.kubernetes.io/instance=curie,app.kubernetes.io/component=worker "*)
    printf '%s\n' '{"items":[{"metadata":{"name":"curie-worker"},"spec":{"replicas":1,"template":{"spec":{"containers":[{"name":"worker","env":[{"name":"CURIE_NAMESPACE","value":"curie"}]}]}}}}]}'
    exit 0
    ;;
  *" apply -f - "*)
    printf 'kubectl apply must not run when proxy identity cannot be provisioned\n' >&2
    exit 99
    ;;
esac
printf 'unexpected kubectl invocation: %s\n' "$*" >&2
exit 64
"#,
    );
    let previous = prepend_path(bin.path());
    let result = async {
        let target = bind_current_cluster("curie", "curie")
            .await
            .expect("bind cluster");
        let (manifests, mcp) = billing_manifests_and_mcp();
        let prepared = prepare(
            &manifests,
            &mcp,
            "",
            &[],
            &target.scope,
            "acme-bot",
            &BTreeMap::new(),
        )
        .expect("prepare")
        .with_proxy_identities(&[sample_proxy_identity(None)])
        .bind_target(target)
        .expect("bind");
        sync(prepared).await
    }
    .await;
    restore_path(previous);

    let err = result.expect_err("deploy must refuse before apply when reconciler is off");
    let text = format!("{err:#}");
    assert!(text.contains("billing"), "{text}");
    assert!(
        text.contains("curie-acme-bot-mcp-billing-proxy-identity"),
        "{text}"
    );
    assert!(
        text.contains("worker.connectorReconciler.enabled=true"),
        "{text}"
    );
    let (class, _) = classify(&err);
    assert_eq!(class, ExitClass::Usage);
}

#[tokio::test]
async fn proof_required_connector_refuses_when_secret_exists_but_key_unregistered_and_reconciler_off(
) {
    let _lock = crate::support::ENV_LOCK.lock().await;
    let bin = tempfile::tempdir().expect("bin");
    test_executable::install_in(
        bin.path(),
        "kubectl",
        r#"#!/bin/sh
case " $* " in
  *" config view "*)
    printf '%s\n' '{"clusters":[{"cluster":{"server":"https://cluster-a.example.com","certificate-authority-data":"Y2EtYQ=="}}]}'
    exit 0
    ;;
  *" get secret "*)
    printf '%s\n' '{"metadata":{"name":"curie-acme-bot-mcp-billing-proxy-identity"},"data":{"identity.json":"e30="}}'
    exit 0
    ;;
  *" get deployment -l app.kubernetes.io/instance=curie,app.kubernetes.io/component=worker "*)
    printf '%s\n' '{"items":[{"metadata":{"name":"curie-worker"},"spec":{"replicas":1,"template":{"spec":{"containers":[{"name":"worker","env":[]}]}}}}]}'
    exit 0
    ;;
  *" apply -f - "*)
    printf 'kubectl apply must not run when key is unregistered and reconciler is off\n' >&2
    exit 99
    ;;
esac
printf 'unexpected kubectl invocation: %s\n' "$*" >&2
exit 64
"#,
    );
    let previous = prepend_path(bin.path());
    let result = async {
        let target = bind_current_cluster("curie", "curie")
            .await
            .expect("bind cluster");
        let (manifests, mcp) = billing_manifests_and_mcp();
        let prepared = prepare(
            &manifests,
            &mcp,
            "",
            &[],
            &target.scope,
            "acme-bot",
            &BTreeMap::new(),
        )
        .expect("prepare")
        .with_proxy_identities(&[sample_proxy_identity(None)])
        .bind_target(target)
        .expect("bind");
        sync(prepared).await
    }
    .await;
    restore_path(previous);

    let err = result.expect_err("deploy must refuse unregistered key when reconciler is off");
    let text = format!("{err:#}");
    assert!(
        text.contains("worker.connectorReconciler.enabled=true"),
        "{text}"
    );
}

#[tokio::test]
async fn peer_caller_refuses_when_its_peer_credential_is_missing_and_reconciler_off() {
    let _lock = crate::support::ENV_LOCK.lock().await;
    let bin = tempfile::tempdir().expect("bin");
    test_executable::install_in(
        bin.path(),
        "kubectl",
        r#"#!/bin/sh
case " $* " in
  *" config view "*)
    printf '%s\n' '{"clusters":[{"cluster":{"server":"https://cluster-a.example.com","certificate-authority-data":"Y2EtYQ=="}}]}'
    exit 0
    ;;
  *" get secret curie-acme-bot-mcp-billing-peer-credential "*)
    printf '%s\n' 'Error from server (NotFound): secrets "curie-acme-bot-mcp-billing-peer-credential" not found' >&2
    exit 1
    ;;
  *" get secret "*)
    printf '%s\n' '{"metadata":{"name":"curie-acme-bot-mcp-billing-proxy-identity"},"data":{"identity.json":"e30="}}'
    exit 0
    ;;
  *" get deployment -l app.kubernetes.io/instance=curie,app.kubernetes.io/component=worker "*)
    printf '%s\n' '{"items":[{"metadata":{"name":"curie-worker"},"spec":{"replicas":1,"template":{"spec":{"containers":[{"name":"worker","env":[]}]}}}}]}'
    exit 0
    ;;
  *" apply -f - "*)
    printf 'kubectl apply must not run without the peer credential\n' >&2
    exit 99
    ;;
esac
printf 'unexpected kubectl invocation: %s\n' "$*" >&2
exit 64
"#,
    );
    let previous = prepend_path(bin.path());
    let result = async {
        let target = bind_current_cluster("curie", "curie")
            .await
            .expect("bind cluster");
        let (manifests, mcp) = billing_manifests_and_mcp();
        let mut identity =
            sample_proxy_identity(Some("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"));
        identity.peer_credential_secret_name =
            Some("curie-acme-bot-mcp-billing-peer-credential".into());
        let prepared = prepare(
            &manifests,
            &mcp,
            "",
            &[],
            &target.scope,
            "acme-bot",
            &BTreeMap::new(),
        )
        .expect("prepare")
        .with_proxy_identities(&[identity])
        .bind_target(target)
        .expect("bind");
        sync(prepared).await
    }
    .await;
    restore_path(previous);

    let err = result.expect_err("deploy must refuse a peer caller without its credential");
    let text = format!("{err:#}");
    assert!(
        text.contains("curie-acme-bot-mcp-billing-peer-credential"),
        "{text}"
    );
    assert!(
        !text.contains("billing (Secret curie-acme-bot-mcp-billing-proxy-identity)"),
        "{text}"
    );
    let (class, _) = classify(&err);
    assert_eq!(class, ExitClass::Usage);
}

#[tokio::test]
async fn proof_required_connector_allows_when_reconciler_enabled_and_preserves_secret() {
    let _lock = crate::support::ENV_LOCK.lock().await;
    let bin = tempfile::tempdir().expect("bin");
    let log_file = bin.path().join("delete.log");
    let script = format!(
        r#"#!/bin/sh
case " $* " in
  *" config view "*)
    printf '%s\n' '{{"clusters":[{{"cluster":{{"server":"https://cluster-a.example.com","certificate-authority-data":"Y2EtYQ=="}}}}]}}'
    exit 0
    ;;
  *" get secret "*)
    printf '%s\n' 'Error from server (NotFound): secrets "curie-acme-bot-mcp-billing-proxy-identity" not found' >&2
    exit 1
    ;;
  *" get deployment -l app.kubernetes.io/instance=curie,app.kubernetes.io/component=worker "*)
    printf '%s\n' '{{"items":[{{"metadata":{{"name":"curie-worker"}},"spec":{{"replicas":1,"template":{{"spec":{{"containers":[{{"name":"worker","env":[{{"name":"CURIE_CONNECTOR_RECONCILE_INTERVAL_S","value":"60"}}]}}]}}}}}}}}]}}'
    exit 0
    ;;
  *" apply -f - "*)
    cat >/dev/null
    exit 0
    ;;
  *" delete "*)
    printf '%s\n' "$*" >> "{}"
    exit 0
    ;;
  *" get deployment curie-acme-bot-mcp-billing "*)
    printf '%s\n' '{{"metadata":{{"generation":1}},"spec":{{"replicas":1}},"status":{{"observedGeneration":1,"replicas":1,"updatedReplicas":1,"readyReplicas":1,"availableReplicas":1}}}}'
    exit 0
    ;;
  *" get replicasets "*)
    printf '%s\n' '{{"items":[]}}'
    exit 0
    ;;
  *" get pods "*)
    printf '%s\n' '{{"items":[]}}'
    exit 0
    ;;
  *" get sandboxtemplates"*)
    printf '%s\n' '{{"items":[]}}'
    exit 0
    ;;
esac
printf 'unexpected kubectl invocation: %s\n' "$*" >&2
exit 64
"#,
        log_file.display()
    );
    test_executable::install_in(bin.path(), "kubectl", &script);
    let previous = prepend_path(bin.path());
    let result = async {
        let target = bind_current_cluster("curie", "curie")
            .await
            .expect("bind cluster");
        let (manifests, mcp) = billing_manifests_and_mcp();
        let prepared = prepare(
            &manifests,
            &mcp,
            "",
            &[],
            &target.scope,
            "acme-bot",
            &BTreeMap::new(),
        )
        .expect("prepare")
        .with_proxy_identities(&[sample_proxy_identity(None)])
        .bind_target(target)
        .expect("bind");
        sync(prepared).await
    }
    .await;
    restore_path(previous);

    result.expect("deploy must proceed when worker reconciler is enabled");
    let delete_args = std::fs::read_to_string(&log_file).expect("prune log");
    assert!(
        delete_args.contains("metadata.name!=curie-acme-bot-mcp-billing-proxy-identity"),
        "CLI prune must preserve proxy identity Secret: {delete_args}"
    );
}

#[tokio::test]
async fn proof_required_connector_allows_when_secret_preprovisioned_and_registered() {
    let _lock = crate::support::ENV_LOCK.lock().await;
    let bin = tempfile::tempdir().expect("bin");
    test_executable::install_in(
        bin.path(),
        "kubectl",
        r#"#!/bin/sh
case " $* " in
  *" config view "*)
    printf '%s\n' '{"clusters":[{"cluster":{"server":"https://cluster-a.example.com","certificate-authority-data":"Y2EtYQ=="}}]}'
    exit 0
    ;;
  *" get secret "*)
    printf '%s\n' '{"metadata":{"name":"curie-acme-bot-mcp-billing-proxy-identity"},"data":{"identity.json":"e30="}}'
    exit 0
    ;;
  *" apply -f - "*)
    cat >/dev/null
    exit 0
    ;;
  *" delete "*)
    exit 0
    ;;
  *" get deployment curie-acme-bot-mcp-billing "*)
    printf '%s\n' '{"metadata":{"generation":1},"spec":{"replicas":1},"status":{"observedGeneration":1,"replicas":1,"updatedReplicas":1,"readyReplicas":1,"availableReplicas":1}}'
    exit 0
    ;;
  *" get replicasets "*)
    printf '%s\n' '{"items":[]}'
    exit 0
    ;;
  *" get pods "*)
    printf '%s\n' '{"items":[]}'
    exit 0
    ;;
  *" get sandboxtemplates"*)
    printf '%s\n' '{"items":[]}'
    exit 0
    ;;
esac
printf 'unexpected kubectl invocation: %s\n' "$*" >&2
exit 64
"#,
    );
    let previous = prepend_path(bin.path());
    let result = async {
        let target = bind_current_cluster("curie", "curie")
            .await
            .expect("bind cluster");
        let (manifests, mcp) = billing_manifests_and_mcp();
        let prepared = prepare(
            &manifests,
            &mcp,
            "",
            &[],
            &target.scope,
            "acme-bot",
            &BTreeMap::new(),
        )
        .expect("prepare")
        .with_proxy_identities(&[sample_proxy_identity(Some(
            "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
        ))])
        .bind_target(target)
        .expect("bind");
        sync(prepared).await
    }
    .await;
    restore_path(previous);

    result.expect("deploy must allow pre-provisioned Secret with registered public key");
}
