//! #6111: the Linear half of `curie factory quickstart`.
//!
//! `--tracker linear --code-host github` validates the Linear API key, reads
//! the factory user and the workspace, checks each `--start-account` is an
//! active person, writes the `factory.trackers` and `factory.bindings`
//! entries with the Linear egress, and binds the agent's `linear=<binding>`
//! surface instead of `github=<repo>`.
//!
//! Only external peers are fixtures. The Linear stand-in follows the GraphQL
//! API as Linear documents it (https://linear.app/developers/graphql): one
//! POST per query, the personal API key as the raw `Authorization` header,
//! errors in a top-level `errors` array, and a rate limit as HTTP 429 with
//! `extensions.code` `RATELIMITED`
//! (https://linear.app/developers/rate-limiting). Its fields are from the
//! published schema,
//! https://github.com/linear/linear/blob/master/packages/sdk/src/schema.graphql:
//! `viewer`, `organization { id urlKey }` and `user(id:) { id active app }`.
//! The GitHub stand-in is `factory_quickstart_jira.rs`'s.
//!
//! Every id, key and URL here is a fixture.

#![cfg(unix)]

use crate::factory_quickstart_jira::{app, generate_pem, github, AppPath};
use crate::support;

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use curie::factory_intake::forge_entries_values;
use curie::factory_quickstart::{
    describe, forge_binding_name, forge_entry_name, forge_secret_name, linear_preflight,
    quickstart_budget, quickstart_plan, Action, BindingTracker, CodeHostKind, ForgeFlags,
    Observation, PlanInput, RecordedIntake, ReleaseRead, SecretUse, TrackerKind, TrackerPlan,
    DEFAULT_AGENT, DEFAULT_DEADLINE_SECONDS, DEFAULT_KIND_NAME, DEFAULT_MODEL,
    DEFAULT_OUTPUT_TOKENS_PER_RUN, LINEAR_DEFAULT_API_URL,
};
use curie::factory_toolchain::AppPreflight;
use serde_json::{json, Value};
use support::{serve, MockServer, Request, Response};

/// Distinctive, so any leak into output, values, plan text or errors is
/// caught by a substring check.
const KEY: &str = "fixture-linear-key-c0ffee5eed0a1b2c3d4e5f60718293a4b5";
const WRONG_KEY: &str = "fixture-linear-key-revoked00000000000000000000000000";
const BOT: &str = "00000000-0000-4000-8000-00000000b07a";
const ORG: &str = "00000000-0000-4000-8000-0000000000f0";
const URL_KEY: &str = "acme";
const STARTER: &str = "00000000-0000-4000-8000-0000000000a1";
const SECOND_STARTER: &str = "00000000-0000-4000-8000-0000000000a2";
const APP_USER: &str = "00000000-0000-4000-8000-0000000000a3";
const SUSPENDED: &str = "00000000-0000-4000-8000-0000000000a4";
const UNKNOWN: &str = "00000000-0000-4000-8000-0000000000ff";

const REPO: &str = "acme/widgets";
const REPO_ID: u64 = 987654;
const RELEASE: &str = "curie";

const USAGE_EXIT: i32 = 2;
const FAILURE_EXIT: i32 = 1;
const TRANSIENT_EXIT: i32 = 3;

fn repos() -> Vec<String> {
    vec![REPO.to_string()]
}

/// How the stand-in answers the viewer query.
#[derive(Clone, Copy)]
enum Viewer {
    Ok,
    /// An `errors` array and no data.
    Errors,
    /// Partial data beside an `errors` array, as Linear answers a query that
    /// partly succeeds.
    PartialWithErrors,
    /// Data without `organization.urlKey` and no errors.
    Incomplete,
    /// HTTP 429 with `extensions.code` `RATELIMITED`.
    RateLimited,
    /// HTTP 200 with an `errors` array whose `message` echoes the request's
    /// `Authorization` value, as a misbehaving proxy or endpoint may.
    EchoesKey,
}

fn graphql(req: &Request) -> (String, Value) {
    let body: Value = serde_json::from_slice(&req.body).unwrap_or(Value::Null);
    let query = body["query"].as_str().unwrap_or_default().to_string();
    (query, body["variables"].clone())
}

/// A Linear GraphQL stand-in at `/graphql`. Every call needs the raw key as
/// `Authorization`, else HTTP 401.
fn linear(viewer: Viewer) -> MockServer {
    serve(move |req| {
        if matches!(viewer, Viewer::EchoesKey) {
            let echoed = req.header("authorization").unwrap_or_default();
            return Response::json(
                200,
                &json!({"data": null, "errors": [{
                    "message": format!("Not authorized: {echoed}"),
                    "extensions": {"code": "FORBIDDEN", "userPresentableMessage": echoed},
                }]})
                .to_string(),
            );
        }
        if req.method != "POST" || req.path != "/graphql" {
            return Response::json(404, r#"{"errors":[{"message":"not found"}]}"#);
        }
        if req.header("authorization") != Some(KEY) {
            return Response::json(
                401,
                r#"{"errors":[{"message":"Authentication required, not authenticated"}]}"#,
            );
        }
        let (query, variables) = graphql(req);
        if query.contains("viewer") {
            let data =
                json!({"viewer": {"id": BOT}, "organization": {"id": ORG, "urlKey": URL_KEY}});
            return match viewer {
                Viewer::Ok => Response::json(200, &json!({"data": data}).to_string()),
                Viewer::Errors => Response::json(
                    400,
                    r#"{"errors":[{"message":"Query failed","path":["organization"]}]}"#,
                ),
                Viewer::PartialWithErrors => Response::json(
                    200,
                    &json!({"data": {"viewer": {"id": BOT}, "organization": null},
                            "errors": [{"message": "Organization unavailable", "path": ["organization"]}]})
                    .to_string(),
                ),
                Viewer::Incomplete => Response::json(
                    200,
                    &json!({"data": {"viewer": {"id": BOT}, "organization": {"id": ORG}}})
                        .to_string(),
                ),
                Viewer::RateLimited => Response::json(
                    429,
                    r#"{"errors":[{"message":"Rate limit exceeded","extensions":{"code":"RATELIMITED"}}]}"#,
                ),
                Viewer::EchoesKey => unreachable!("answered above"),
            };
        }
        if query.contains("user(") {
            let id = variables["id"].as_str().unwrap_or_default().to_string();
            let (active, app) = match id.as_str() {
                STARTER | SECOND_STARTER => (true, false),
                APP_USER => (true, true),
                SUSPENDED => (false, false),
                _ => {
                    return Response::json(
                        200,
                        &json!({"data": null, "errors": [{"message": "Entity not found", "path": ["user"],
                                "extensions": {"code": "INPUT_ERROR"}}]})
                            .to_string(),
                    )
                }
            };
            return Response::json(
                200,
                &json!({"data": {"user": {"id": id, "active": active, "app": app}}}).to_string(),
            );
        }
        Response::json(400, r#"{"errors":[{"message":"unknown query"}]}"#)
    })
}

fn endpoint(server: &MockServer) -> String {
    format!("{}/graphql", server.base_url)
}

fn key_file(dir: &Path, contents: &str) -> PathBuf {
    let path = dir.join("linear-key");
    fs::write(&path, contents).unwrap();
    path
}

fn flags(url: &str, key_file: &Path) -> ForgeFlags {
    ForgeFlags {
        code_host: CodeHostKind::Github,
        tracker: TrackerKind::Linear,
        forge_url: Some(url.to_string()),
        token_file: Some(key_file.to_path_buf()),
        start_accounts: vec![STARTER.to_string(), SECOND_STARTER.to_string()],
        ..ForgeFlags::default()
    }
}

fn assert_no_key(text: &str, what: &str) {
    for key in [KEY, WRONG_KEY] {
        assert!(!text.contains(key), "{what} carries a Linear key: {text}");
    }
}

fn exit_code(error: &anyhow::Error) -> i32 {
    error
        .downcast_ref::<curie::exit::CliError>()
        .unwrap_or_else(|| panic!("a CliError: {error:#}"))
        .class
        .code()
}

fn user_lookups(server: &MockServer) -> Vec<String> {
    server
        .recorded()
        .iter()
        .map(graphql)
        .filter(|(query, _)| query.contains("user("))
        .filter_map(|(_, variables)| variables["id"].as_str().map(str::to_string))
        .collect()
}

/// Refuses `forge` with `code`, naming every `named` fragment and never the
/// key, then shows the valid flags still pass against a fresh stand-in.
async fn refused(
    forge: &ForgeFlags,
    app: &AppPreflight,
    dir: &Path,
    code: i32,
    named: &[&str],
) -> String {
    let error = linear_preflight(forge, &repos(), app, RELEASE)
        .await
        .expect_err("refused");
    let text = format!("{error:#}\n{error:?}");
    assert_eq!(exit_code(&error), code, "{text}");
    for fragment in named {
        assert!(text.contains(fragment), "names {fragment}: {text}");
    }
    assert_no_key(&text, "the refusal");
    let server = linear(Viewer::Ok);
    linear_preflight(
        &flags(&endpoint(&server), &key_file(dir, KEY)),
        &repos(),
        app,
        RELEASE,
    )
    .await
    .expect("liveness: the valid key and accounts pass");
    text
}

// ---------------------------------------------------------------------------
// Preflight (in process)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn linear_preflight_writes_tracker_binding_and_egress() {
    let _env = support::ENV_LOCK.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let (github, server) = (github(), linear(Viewer::Ok));
    let app = app(&github, dir.path(), AppPath::Install).await;
    let keys = key_file(dir.path(), &format!("{KEY}\n"));
    let api = endpoint(&server);

    let plan = linear_preflight(&flags(&api, &keys), &repos(), &app, RELEASE)
        .await
        .expect("a valid key, workspace and allowlist pass");

    let port: u16 = server.base_url.rsplit_once(':').unwrap().1.parse().unwrap();
    let name = forge_entry_name("linear", &api);
    let secret = forge_secret_name(RELEASE, &name);
    let egress = json!([{"cidr": "127.0.0.1/32", "ports": [{"protocol": "TCP", "port": port}]}]);
    assert_eq!(plan.kind, BindingTracker::Linear);
    assert_eq!(
        plan.tracker,
        json!({
            "name": name,
            "kind": "linear",
            "host": "linear.app",
            "apiUrl": api,
            "label": "curie-factory",
            "mention": BOT,
            "workspaceUrlKey": URL_KEY,
            "credential": {"type": "static_token", "existingSecret": secret, "existingSecretKey": "token"},
            "egress": egress,
        })
    );
    let binding_name = forge_binding_name(&name, ORG);
    assert_eq!(
        plan.binding,
        json!({
            "name": binding_name,
            "tracker": name,
            "trackerScopeId": ORG,
            "repos": [{"alias": "widgets", "codeHost": "github", "projectId": REPO_ID.to_string(), "path": REPO}],
            "defaultRepo": "widgets",
            "startAuthority": {"type": "allowlist", "accounts": [STARTER, SECOND_STARTER]},
        })
    );
    assert_eq!(plan.binding_name, binding_name);
    assert_eq!(plan.secret_name, secret);
    assert_eq!(plan.secret, SecretUse::Create);
    assert_eq!(plan.surface().spec(), format!("linear={binding_name}"));

    for req in server.recorded() {
        assert_eq!(
            req.header("authorization"),
            Some(KEY),
            "the raw key, no Bearer"
        );
        assert_eq!(req.method, "POST");
    }
    assert_eq!(user_lookups(&server), [STARTER, SECOND_STARTER]);
    for req in github.recorded() {
        assert_no_key(req.header("authorization").unwrap_or_default(), "GitHub");
    }
    assert_no_key(&format!("{plan:?}"), "the plan");
}

#[tokio::test]
async fn linear_preflight_refuses_an_expired_or_revoked_key() {
    let _env = support::ENV_LOCK.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let (github, server) = (github(), linear(Viewer::Ok));
    let app = app(&github, dir.path(), AppPath::Install).await;
    let forge = flags(&endpoint(&server), &key_file(dir.path(), WRONG_KEY));
    refused(
        &forge,
        &app,
        dir.path(),
        USAGE_EXIT,
        &["--token-file", "401", "revoked or expired"],
    )
    .await;
    assert!(
        user_lookups(&server).is_empty(),
        "no start account is read with a refused key"
    );
}

#[tokio::test]
async fn linear_preflight_refuses_a_graphql_errors_array() {
    let _env = support::ENV_LOCK.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let (github, server) = (github(), linear(Viewer::Errors));
    let app = app(&github, dir.path(), AppPath::Install).await;
    let forge = flags(&endpoint(&server), &key_file(dir.path(), KEY));
    refused(
        &forge,
        &app,
        dir.path(),
        FAILURE_EXIT,
        &["HTTP 400", "no error code", "nothing was applied"],
    )
    .await;
}

#[tokio::test]
async fn linear_preflight_refuses_partial_data() {
    let _env = support::ENV_LOCK.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let github = github();
    let app = app(&github, dir.path(), AppPath::Install).await;
    for (viewer, named) in [
        (Viewer::PartialWithErrors, "HTTP 200"),
        (Viewer::Incomplete, "organization.urlKey"),
    ] {
        let server = linear(viewer);
        let forge = flags(&endpoint(&server), &key_file(dir.path(), KEY));
        refused(&forge, &app, dir.path(), FAILURE_EXIT, &[named]).await;
        assert!(
            user_lookups(&server).is_empty(),
            "{named}: nothing more is read"
        );
    }
}

/// No text Linear writes reaches the user: only the HTTP status and the
/// `extensions.code` values, so an endpoint that echoes the key in an error
/// message cannot print it.
#[tokio::test]
async fn linear_preflight_never_repeats_a_graphql_error_message() {
    let _env = support::ENV_LOCK.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let (github, server) = (github(), linear(Viewer::EchoesKey));
    let app = app(&github, dir.path(), AppPath::Install).await;
    let forge = flags(&endpoint(&server), &key_file(dir.path(), KEY));
    let text = refused(
        &forge,
        &app,
        dir.path(),
        FAILURE_EXIT,
        &["HTTP 200", "FORBIDDEN", "nothing was applied"],
    )
    .await;
    assert!(!text.contains("Not authorized"), "{text}");
    assert!(!server.recorded().is_empty(), "the stand-in was reached");
}

#[tokio::test]
async fn linear_preflight_rate_limit_is_transient() {
    let _env = support::ENV_LOCK.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let (github, server) = (github(), linear(Viewer::RateLimited));
    let app = app(&github, dir.path(), AppPath::Install).await;
    let forge = flags(&endpoint(&server), &key_file(dir.path(), KEY));
    refused(
        &forge,
        &app,
        dir.path(),
        TRANSIENT_EXIT,
        &["rate limited", "429"],
    )
    .await;
}

#[tokio::test]
async fn linear_preflight_refuses_the_factory_user_as_a_start_account() {
    let _env = support::ENV_LOCK.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let (github, server) = (github(), linear(Viewer::Ok));
    let app = app(&github, dir.path(), AppPath::Install).await;
    let mut forge = flags(&endpoint(&server), &key_file(dir.path(), KEY));
    forge.start_accounts = vec![BOT.to_string()];
    refused(
        &forge,
        &app,
        dir.path(),
        USAGE_EXIT,
        &["--start-account", BOT, "factory user"],
    )
    .await;
    assert!(user_lookups(&server).is_empty());
}

#[tokio::test]
async fn linear_preflight_refuses_app_inactive_and_unknown_start_accounts() {
    let _env = support::ENV_LOCK.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let github = github();
    let app = app(&github, dir.path(), AppPath::Install).await;
    for (account, named) in [
        (APP_USER, "app user"),
        (SUSPENDED, "not active"),
        (UNKNOWN, "INPUT_ERROR"),
    ] {
        let server = linear(Viewer::Ok);
        let mut forge = flags(&endpoint(&server), &key_file(dir.path(), KEY));
        forge.start_accounts = vec![STARTER.to_string(), account.to_string()];
        refused(
            &forge,
            &app,
            dir.path(),
            USAGE_EXIT,
            &["--start-account", account, named],
        )
        .await;
    }
}

#[tokio::test]
async fn linear_preflight_refuses_a_key_file_with_a_control_character_or_none() {
    let _env = support::ENV_LOCK.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let (github, server) = (github(), linear(Viewer::Ok));
    let app = app(&github, dir.path(), AppPath::Install).await;
    for (case, contents, named) in [
        (
            "control character",
            format!("fixture-linear-key-\u{7}{KEY}"),
            "control character",
        ),
        ("line break", format!("{KEY}\n{KEY}"), "control character"),
        ("empty", " \n".to_string(), "is empty"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let forge = flags(&endpoint(&server), &key_file(dir.path(), &contents));
        let text = refused(
            &forge,
            &app,
            dir.path(),
            USAGE_EXIT,
            &["--token-file", named],
        )
        .await;
        assert!(!text.contains("fixture-linear-key-"), "{case}: {text}");
    }
    let before_liveness = server.recorded().len();
    assert_eq!(
        before_liveness, 0,
        "no request is made with an unusable key file"
    );
}

// ---------------------------------------------------------------------------
// Plan, describe and values (pure)
// ---------------------------------------------------------------------------

const BINDING: &str = "linear-binding";
const TRACKER: &str = "linear-tracker";
const SECRET: &str = "curie-linear-token";

fn fixture_plan() -> TrackerPlan {
    TrackerPlan {
        kind: BindingTracker::Linear,
        tracker: json!({
            "name": TRACKER,
            "kind": "linear",
            "host": "linear.app",
            "apiUrl": LINEAR_DEFAULT_API_URL,
            "label": "curie-factory",
            "mention": BOT,
            "workspaceUrlKey": URL_KEY,
            "credential": {"type": "static_token", "existingSecret": SECRET, "existingSecretKey": "token"},
            "egress": [{"cidr": "192.0.2.20/32", "ports": [{"protocol": "TCP", "port": 443}], "host": "api.linear.app"}],
        }),
        binding: json!({
            "name": BINDING,
            "tracker": TRACKER,
            "trackerScopeId": ORG,
            "repos": [{"alias": "widgets", "codeHost": "github", "projectId": REPO_ID.to_string(), "path": REPO}],
            "defaultRepo": "widgets",
            "startAuthority": {"type": "allowlist", "accounts": [STARTER]},
        }),
        egress: Vec::new(),
        secret_name: SECRET.into(),
        secret_key: "token".into(),
        token_file: PathBuf::from("/keys/linear-key"),
        binding_name: BINDING.into(),
        recorded_tracker: None,
        recorded_binding: None,
        secret: SecretUse::Create,
        observation: Observation::default(),
    }
}

fn input() -> PlanInput {
    PlanInput {
        repos: repos(),
        app_id: Some("12345".into()),
        private_key_file: Some("/keys/app.pem".into()),
        explicit_context: Some("kind-curie-factory".into()),
        current_context: None,
        kind_name: DEFAULT_KIND_NAME.into(),
        cluster_provider: Some(curie::factory_quickstart::ClusterProvider::Kind),
        host_env: curie::factory_quickstart::HostClusterEnv::default(),
        existing_kind_clusters: Vec::new(),
        existing_k3d_clusters: Vec::new(),
        namespace: "curie".into(),
        release: RELEASE.into(),
        model: DEFAULT_MODEL.into(),
        org: None,
        execution_deadline_seconds: DEFAULT_DEADLINE_SECONDS,
        budget_usd: quickstart_budget(None, DEFAULT_MODEL),
        output_tokens: DEFAULT_OUTPUT_TOKENS_PER_RUN,
        limit_flags: Vec::new(),
        chart: "charts/curie".into(),
        credential_in_env: true,
        release_has_real_model: false,
        chart_explicit: false,
        interactive: true,
        release_read: ReleaseRead::NotAtTarget,
        agent: DEFAULT_AGENT.into(),
        label: None,
        plugin_dir: None,
        model_explicit: false,
        recorded: None,
        bindings: Vec::new(),
        runner_image: None,
        tracker: Some(fixture_plan()),
    }
}

fn pinned_tmpdir() {
    let dir = "/tmp/factory-quickstart-golden";
    fs::create_dir_all(dir).unwrap();
    std::env::set_var("TMPDIR", dir);
}

fn action_names(actions: &[Action]) -> Vec<&'static str> {
    actions
        .iter()
        .map(|action| match action {
            Action::External { .. } => "external",
            Action::Cluster { .. } => "cluster",
            Action::Register { .. } => "register",
            Action::Intake(_) => "intake",
            Action::Tracker(_) => "tracker",
            Action::ForgeEgress { .. } => "egress",
            Action::RunnerEnv { .. } => "runner-env",
            Action::TriggerLabel { .. } => "label",
            Action::Deploy { .. } => "deploy",
        })
        .collect()
}

#[test]
fn linear_install_plan_writes_the_tracker_and_binds_the_linear_surface() {
    pinned_tmpdir();
    let planned = quickstart_plan(&input()).expect("the linear plan builds");
    assert_eq!(
        action_names(&planned.actions),
        [
            "external",
            "cluster",
            "intake",
            "tracker",
            "runner-env",
            "deploy"
        ]
    );
    let lines = describe(&planned);
    let line = format!("Write the Linear tracker and binding `{BINDING}` and Secret {SECRET}");
    assert!(lines.contains(&line), "{lines:#?}");
    assert!(
        lines.iter().any(|line| line.contains("cluster surfaces")
            && line.ends_with(&format!("--add linear={BINDING}"))),
        "{lines:#?}"
    );
    assert!(
        lines
            .iter()
            .any(|line| line.contains(&format!("initial surface linear={BINDING}"))),
        "{lines:#?}"
    );
    assert!(
        lines
            .iter()
            .all(|line| !line.contains("github=acme/widgets")),
        "{lines:#?}"
    );
    assert_no_key(&lines.join("\n"), "the describe output");

    // Liveness: without the tracker plan each repository binds github=.
    let mut plain = input();
    plain.tracker = None;
    let planned = quickstart_plan(&plain).unwrap();
    assert!(!action_names(&planned.actions).contains(&"tracker"));
    assert!(describe(&planned)
        .iter()
        .any(|line| line.ends_with("--add github=acme/widgets")));
}

#[test]
fn linear_add_agent_refuses_a_recorded_binding_on_another_workspace() {
    pinned_tmpdir();
    let mut add = input();
    add.app_id = None;
    add.private_key_file = None;
    add.agent = "linear-factory".into();
    add.recorded = Some(RecordedIntake {
        app_id: "12345".into(),
        install_label: "curie-factory".into(),
        repo_allowlist: repos(),
        pem_secret: "curie-github-app".into(),
        pem_secret_key: "private-key".into(),
    });
    let plan = fixture_plan();
    let mut binding = plan.binding.clone();
    binding["trackerScopeId"] = json!("00000000-0000-4000-8000-0000000000f1");
    let tracker_plan = add.tracker.as_mut().unwrap();
    tracker_plan.recorded_tracker = Some(plan.tracker.clone());
    tracker_plan.recorded_binding = Some(binding);
    tracker_plan.secret = SecretUse::Reuse;
    let error = quickstart_plan(&add).expect_err("a differing workspace is refused");
    let text = format!("{error:#}");
    assert_eq!(exit_code(&error), USAGE_EXIT, "{text}");
    let cli = error.downcast_ref::<curie::exit::CliError>().unwrap();
    let fix = cli.fix.clone().unwrap_or_default();
    assert!(text.contains("Linear binding `linear-binding`"), "{text}");
    assert!(text.contains("trackerScopeId"), "{text}");
    assert!(fix.contains("--token-file (the key's workspace)"), "{fix}");

    // Liveness: the identical recorded entries are served as is.
    let tracker_plan = add.tracker.as_mut().unwrap();
    tracker_plan.recorded_binding = Some(plan.binding.clone());
    let planned = quickstart_plan(&add).expect("identical entries are served");
    assert_eq!(
        action_names(&planned.actions),
        ["egress", "label", "runner-env", "deploy"]
    );
}

#[test]
fn linear_forge_values_put_the_tracker_and_binding_beside_github() {
    let plan = fixture_plan();
    let github_tracker = json!({"name": "github", "kind": "github", "host": "github.com", "apiUrl": "https://api.github.com", "label": "curie-factory", "mention": "acme-factory[bot]"});
    let recorded = json!({"factory": {"enabled": true, "trackers": [github_tracker]}});
    let values = forge_entries_values(&recorded, &plan).unwrap();
    assert_eq!(
        values,
        json!({"factory": {
            "trackers": [github_tracker, plan.tracker],
            "bindings": [plan.binding],
        }})
    );
    assert_no_key(&values.to_string(), "the values");
}

// ---------------------------------------------------------------------------
// The command (binary)
// ---------------------------------------------------------------------------

struct Run {
    code: i32,
    stdout: String,
    stderr: String,
}

struct Cli {
    dir: tempfile::TempDir,
}

impl Cli {
    /// Stub kubectl, helm, kind and docker on PATH that log and fail.
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().join("bin");
        fs::create_dir_all(&bin).unwrap();
        for tool in ["kubectl", "helm", "kind", "docker"] {
            let path = bin.join(tool);
            fs::write(
                &path,
                "#!/bin/sh\necho \"$(basename \"$0\") $*\" >> \"$SHIM_LOG\"\nexit 1\n",
            )
            .unwrap();
            fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
        }
        fs::write(
            dir.path().join("kubeconfig"),
            "apiVersion: v1\nkind: Config\ncurrent-context: \"\"\ncontexts:\n  - name: kind-curie-factory\n    context:\n      cluster: fixture\nclusters:\n  - name: fixture\n    cluster:\n      server: https://127.0.0.1:9\n",
        )
        .unwrap();
        generate_pem(&dir.path().join("app.pem"));
        Self { dir }
    }

    fn run(&self, linear: &MockServer, github: &MockServer, key: &str, extra: &[&str]) -> Run {
        let key_file = key_file(self.dir.path(), key);
        let output = Command::new(env!("CARGO_BIN_EXE_curie"))
            .args([
                "factory",
                "quickstart",
                "--repo",
                REPO,
                "--context",
                "kind-curie-factory",
                "--tracker",
                "linear",
                "--code-host",
                "github",
                "--forge-url",
                &endpoint(linear),
                "--start-account",
                STARTER,
                "--app-id",
                "1234567",
                "--json",
            ])
            .arg("--token-file")
            .arg(&key_file)
            .arg("--private-key-file")
            .arg(self.dir.path().join("app.pem"))
            .arg("--chart")
            .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../charts/curie"))
            .args(extra)
            .env(
                "PATH",
                format!("{}:/usr/bin:/bin", self.dir.path().join("bin").display()),
            )
            .env("SHIM_LOG", self.dir.path().join("shim.log"))
            .env("HOME", self.dir.path())
            .env("TMPDIR", self.dir.path())
            .env("KUBECONFIG", self.dir.path().join("kubeconfig"))
            .env("CURIE_CREDENTIALS", "sk-or-fixture")
            .env("CURIE_GITHUB_API_URL", &github.base_url)
            .env_remove("CURIE_API_URL")
            .env_remove("CI")
            .env("NO_COLOR", "1")
            .stdin(Stdio::null())
            .output()
            .unwrap();
        Run {
            code: output.status.code().unwrap_or(-1),
            stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
        }
    }

    fn cluster_calls(&self) -> Vec<String> {
        fs::read_to_string(self.dir.path().join("shim.log"))
            .unwrap_or_default()
            .lines()
            .filter(|line| line.starts_with("helm ") || line.starts_with("kubectl "))
            .map(str::to_string)
            .collect()
    }
}

/// The finishing pass validates the key before any helm or kubectl call, so
/// a refused key mutates nothing and the `--json` error is `{error, fix}`.
#[test]
fn factory_quickstart_linear_refuses_an_expired_key_before_any_cluster_call() {
    let cli = Cli::new();
    let (github, server) = (github(), linear(Viewer::Ok));
    let run = cli.run(&server, &github, WRONG_KEY, &[]);
    let all = format!("{}{}", run.stdout, run.stderr);
    assert_eq!(run.code, USAGE_EXIT, "{all}");
    let error: Value = serde_json::from_str(run.stdout.trim()).expect("one --json error object");
    let text = error["error"].as_str().expect("error");
    assert!(
        text.contains("--token-file") && text.contains("401"),
        "{error}"
    );
    assert!(
        error["fix"]
            .as_str()
            .is_some_and(|fix| fix.contains("API key")),
        "{error}"
    );
    assert_no_key(&all, "the command output");
    assert!(
        !server.recorded().is_empty(),
        "the preflight reached Linear"
    );
    assert_eq!(cli.cluster_calls(), Vec::<String>::new());

    // Liveness: the right key passes the preflight (the start account is
    // read) and the run goes on to the cluster, never naming the key.
    let (github, server) = (self::github(), linear(Viewer::Ok));
    let run = cli.run(&server, &github, KEY, &[]);
    let all = format!("{}{}", run.stdout, run.stderr);
    assert_eq!(user_lookups(&server), [STARTER], "{all}");
    assert!(!all.contains("401"), "{all}");
    assert!(!cli.cluster_calls().is_empty(), "{all}");
    assert_no_key(&all, "the command output");
}

#[test]
fn factory_quickstart_linear_json_error_never_carries_an_echoed_key() {
    let cli = Cli::new();
    let (github, server) = (github(), linear(Viewer::EchoesKey));
    let run = cli.run(&server, &github, KEY, &[]);
    let all = format!("{}{}", run.stdout, run.stderr);
    assert_eq!(run.code, FAILURE_EXIT, "{all}");
    let error: Value = serde_json::from_str(run.stdout.trim()).expect("one --json error object");
    let text = error["error"].as_str().expect("error");
    assert!(
        text.contains("FORBIDDEN") && text.contains("HTTP 200"),
        "{error}"
    );
    assert!(!all.contains("Not authorized"), "{all}");
    assert_no_key(&all, "the command output");
    assert_eq!(cli.cluster_calls(), Vec::<String>::new());
}

#[test]
fn factory_quickstart_linear_dry_run_describes_the_reads_and_makes_none() {
    let cli = Cli::new();
    let (github, server) = (github(), linear(Viewer::Ok));
    let run = cli.run(&server, &github, KEY, &["--dry-run"]);
    assert_eq!(run.code, 0, "{}{}", run.stdout, run.stderr);
    let body: Value = serde_json::from_str(&run.stdout).expect("one plan object");
    let lines: Vec<&str> = body["plan"]
        .as_array()
        .expect("plan lines")
        .iter()
        .map(|line| line.as_str().unwrap())
        .collect();
    let name = forge_entry_name("linear", &endpoint(&server));
    let binding = format!("{name}-<workspace id>");
    let secret = forge_secret_name(RELEASE, &name);
    let line = format!("Write the Linear tracker and binding `{binding}` and Secret {secret}");
    assert!(lines.contains(&line.as_str()), "{lines:#?}");
    assert!(
        lines
            .iter()
            .any(|line| line.contains(&endpoint(&server)) && line.contains(STARTER)),
        "{lines:#?}"
    );
    assert!(
        lines
            .iter()
            .any(|line| line.ends_with(&format!("--add linear={binding}"))),
        "{lines:#?}"
    );
    assert!(
        server.recorded().is_empty(),
        "a dry run reads nothing from Linear"
    );
    assert_no_key(&run.stdout, "the dry run");
}
