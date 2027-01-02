//! The Linear tracker for `curie factory quickstart` (#6111).
//!
//! Linear is a tracker only and pairs here with the GitHub code host. The
//! GitHub flow runs as for Jira Cloud and this module adds to it: [`check`]
//! refuses unusable flags before any read, [`preflight`] validates the API
//! key, reads the factory user and the workspace, checks each start account
//! is an active person, and reads the bound repositories' ids. Its
//! [`TrackerPlan`] is written by the same tracker action as Jira's, and the
//! agent binds `linear=<binding>`.
//!
//! The reads follow Linear's GraphQL API (https://linear.app/developers/graphql):
//! one POST of a query document to the endpoint, the personal API key as the
//! raw `Authorization` header with no `Bearer` prefix, errors in a top-level
//! `errors` array (also beside partial `data` on HTTP 200), and a rate limit
//! as HTTP 429 with `extensions.code` `RATELIMITED`
//! (https://linear.app/developers/rate-limiting). Fields are from the
//! published schema,
//! https://github.com/linear/linear/blob/master/packages/sdk/src/schema.graphql:
//! `Query.viewer: User!`, `Query.organization: Organization!`,
//! `Query.user(id: String!): User!`, `User.id`, `User.active`, `User.app`,
//! `Organization.id` and `Organization.urlKey`.
//!
//! The key is read from `--token-file` and goes only into the Secret and the
//! Authorization header of the preflight reads. It never reaches values, the
//! plan, argv, or any message.

use std::path::PathBuf;
use std::time::Duration;

use anyhow::Result;
use serde_json::{json, Value};

use super::instance;
use super::jira_cloud::{self, binding_value, new_tracker_plan, StartAuthority, TrackerPlan};
use super::{
    forge_egress_entries, resolve_host, BindingTracker, CodeHostKind, EgressEntry, ForgeFlags,
};
use crate::exit::CliError;
use crate::factory_toolchain::AppPreflight;

/// The tracker kind this module writes.
pub const TRACKER_KIND: &str = "linear";
/// Linear's GraphQL endpoint, the default `--forge-url`.
pub const DEFAULT_API_URL: &str = "https://api.linear.app/graphql";
/// The web host issue links are built on.
pub const WEB_HOST: &str = "linear.app";

const KEY_FIX: &str = "create a personal API key for the factory user in Linear under Settings, Security and access, write it to the --token-file file, and rerun";

const VIEWER_QUERY: &str =
    "query CurieQuickstartViewer { viewer { id } organization { id urlKey } }";
const USER_QUERY: &str =
    "query CurieQuickstartUser($id: String!) { user(id: $id) { id active app } }";

fn usage(message: impl Into<String>, fix: impl Into<String>) -> anyhow::Error {
    CliError::usage(message.into()).with_fix(fix.into()).into()
}

/// The refusal of `--tracker linear` beside a code host other than GitHub.
pub(super) fn pairing_refusal(code_host: CodeHostKind) -> anyhow::Error {
    let kind = clap::ValueEnum::to_possible_value(&code_host)
        .map(|value| value.get_name().to_string())
        .unwrap_or_default();
    usage(
        format!("--tracker linear pairs only with --code-host github in quickstart, not --code-host {kind}"),
        "pass --code-host github, or write the Linear tracker and binding by hand as docs/guides/factory-quickstart-reference.md#linear shows",
    )
}

/// Whether `value` is a Linear id as the API writes one: a lowercase UUID.
fn linear_id(value: &str) -> bool {
    value.len() == 36
        && value.char_indices().all(|(i, c)| match i {
            8 | 13 | 18 | 23 => c == '-',
            _ => c.is_ascii_digit() || ('a'..='f').contains(&c),
        })
}

/// Whether `value` is a workspace URL key as the API config accepts one.
fn url_key(value: &str) -> bool {
    let bytes = value.as_bytes();
    let edge = |b: &u8| b.is_ascii_alphanumeric();
    (1..=64).contains(&bytes.len())
        && bytes.first().is_some_and(edge)
        && bytes.last().is_some_and(edge)
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || *b == b'_' || *b == b'-')
}

/// The Linear flags, checked and parsed.
#[derive(Debug, Clone)]
pub(super) struct LinearFlags {
    /// The GraphQL endpoint, without a trailing slash.
    pub api_url: String,
    pub parsed: reqwest::Url,
    pub token_file: PathBuf,
    /// Lowercased Linear user ids, deduplicated.
    pub accounts: Vec<String>,
}

const URL_FORM: &str =
    "omit --forge-url for https://api.linear.app/graphql, or pass an https GraphQL endpoint";

/// No error repeats `raw`: a pasted endpoint can carry a password or a key.
fn parse_url(raw: &str) -> Result<(String, reqwest::Url)> {
    let parsed = reqwest::Url::parse(raw)
        .map_err(|error| usage(format!("--forge-url is not a URL: {error}"), URL_FORM))?;
    if !jira_cloud::secure_scheme(&parsed) {
        return Err(usage(
            "--forge-url must use https; plain http is accepted only for localhost",
            URL_FORM,
        ));
    }
    if parsed.host_str().is_none_or(str::is_empty) {
        return Err(usage("--forge-url names no host", URL_FORM));
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(usage(
            "--forge-url must not carry credentials; the key is read from --token-file",
            "drop the user and password from --forge-url",
        ));
    }
    if parsed.query().is_some() || parsed.fragment().is_some() {
        return Err(usage(
            "--forge-url must not carry a query or fragment",
            URL_FORM,
        ));
    }
    let path = parsed.path().trim_end_matches('/');
    Ok((
        format!("{}{path}", parsed.origin().ascii_serialization()),
        parsed,
    ))
}

/// Checks and parses the Linear flags beside GitHub. Pure: reads no file and
/// no network.
pub(super) fn flags(forge: &ForgeFlags) -> Result<LinearFlags> {
    let refused = [
        (
            "--forge-username",
            forge.forge_username.is_some(),
            "a Linear API key needs no username",
        ),
        (
            "--start-group",
            forge.start_group.is_some(),
            "Linear has no group the factory reads; name each person with --start-account",
        ),
        (
            "--review-account",
            !forge.review_accounts.is_empty(),
            "reviews are counted on the GitHub code host, which reports write access",
        ),
        (
            "--ca-file",
            forge.ca_file.is_some(),
            "Linear serves a public certificate",
        ),
        (
            "--tracker-url",
            forge.tracker_url.is_some(),
            "the Linear endpoint is --forge-url",
        ),
        (
            "--tracker-token-file",
            forge.tracker_token_file.is_some(),
            "the Linear API key file is --token-file",
        ),
    ];
    if let Some((flag, _, why)) = refused.iter().find(|(_, set, _)| *set) {
        return Err(usage(
            format!("{flag} does not apply to --tracker linear: {why}"),
            format!("drop {flag}"),
        ));
    }
    let (api_url, parsed) = parse_url(forge.forge_url.as_deref().unwrap_or(DEFAULT_API_URL))?;
    let token_file = forge.token_file.clone().ok_or_else(|| {
        usage(
            "--tracker linear needs --token-file, a file holding the factory user's Linear API key",
            KEY_FIX,
        )
    })?;
    let start_fix = "pass --start-account <Linear user id> (repeatable), the id of each person who may start work";
    if forge.start_accounts.is_empty() {
        return Err(usage(
            "--tracker linear needs who may start work: --start-account",
            start_fix,
        ));
    }
    let mut accounts: Vec<String> = Vec::new();
    for account in &forge.start_accounts {
        let id = account.trim().to_ascii_lowercase();
        if id.is_empty() {
            return Err(usage(
                "--start-account is empty; --start-account names who may start work",
                start_fix,
            ));
        }
        if !linear_id(&id) {
            return Err(usage(
                format!("--start-account {account:?} is not a Linear user id (a UUID)"),
                start_fix,
            ));
        }
        if !accounts.contains(&id) {
            accounts.push(id);
        }
    }
    Ok(LinearFlags {
        api_url,
        parsed,
        token_file,
        accounts,
    })
}

/// Refuses a Linear flag set this build cannot run, before any read.
pub(super) fn check(forge: &ForgeFlags) -> Result<()> {
    flags(forge).map(|_| ())
}

/// The `factory.trackers[]` entry of a new Linear workspace, under its
/// derived name with the default label and the release's Secret for it.
/// `mention` is the factory user's id.
fn tracker_value(
    release: &str,
    api_url: &str,
    mention: &str,
    workspace_url_key: &str,
    egress: &[EgressEntry],
) -> Value {
    let name = super::forge_entry_name(TRACKER_KIND, api_url);
    json!({
        "name": name,
        "kind": TRACKER_KIND,
        "host": WEB_HOST,
        "apiUrl": api_url,
        "label": crate::factory_app::DEFAULT_LABEL,
        "mention": mention,
        "workspaceUrlKey": workspace_url_key,
        "credential": {
            "type": "static_token",
            "existingSecret": super::forge_secret_name(release, &name),
            "existingSecretKey": instance::TOKEN_KEY,
        },
        "egress": egress,
    })
}

/// A `--dry-run` stand-in for the plan: what can be known without a read,
/// plus the lines describing the reads [`preflight`] would make.
pub(super) fn described(
    forge: &ForgeFlags,
    repos: &[String],
    release: &str,
) -> Result<(TrackerPlan, Vec<String>)> {
    let flags = flags(forge)?;
    let api = &flags.api_url;
    let mut reads = vec![
        format!(
            "# read the Linear API key from --token-file {} (never printed)",
            flags.token_file.display()
        ),
        format!("# POST {api} {VIEWER_QUERY} for the factory user and the workspace"),
    ];
    reads.extend(flags.accounts.iter().map(|account| {
        format!("# POST {api} user(id: {account}) and require an active person, not the factory user or an app")
    }));
    let github = crate::github_app::github_api_url(crate::github_app::DEFAULT_CLONE_BASE);
    reads.extend(repos.iter().map(|repo| {
        format!("# GET {github}/repos/{repo} with the App installation token for its id")
    }));
    let ids: Vec<(String, String)> = repos
        .iter()
        .map(|repo| (repo.clone(), "<repository id>".to_string()))
        .collect();
    let tracker = tracker_value(
        release,
        api,
        "<factory user id>",
        "<workspace url key>",
        &[],
    );
    let name = tracker["name"].as_str().unwrap_or_default().to_string();
    let scope = "<workspace id>";
    let mut binding = binding_value(
        &name,
        scope,
        crate::factory_intake::GITHUB_ENTRY,
        &ids,
        &StartAuthority::Accounts(flags.accounts),
    );
    binding["name"] = json!(format!("{name}-{scope}"));
    Ok((
        new_tracker_plan(
            BindingTracker::Linear,
            tracker,
            binding,
            Vec::new(),
            flags.token_file,
        ),
        reads,
    ))
}

/// The key in `path`: trimmed, and refused when it holds a control
/// character, which no header value carries.
fn read_key(path: &std::path::Path) -> Result<String> {
    let key = jira_cloud::read_token(path, BindingTracker::Linear)?;
    if key.chars().any(char::is_control) {
        return Err(usage(
            format!(
                "--token-file {} holds a line break or other control character inside the key",
                path.display()
            ),
            "write only the Linear API key to the file, on one line, and rerun",
        ));
    }
    Ok(key)
}

/// One Linear GraphQL answer: its `data`, or, for a non-empty `errors`
/// array (partial `data` included), the HTTP status and the errors'
/// `extensions.code` values. An error's `message` is never kept: it is text
/// the server writes, and may repeat the request's `Authorization` value.
enum Answer {
    Data(Value),
    Errors(String),
}

/// `HTTP <status>, codes A, B` from an `errors` array: only codes that look
/// like Linear's (`RATELIMITED`, `INPUT_ERROR`), at most three.
fn error_summary(status: u16, errors: &[Value]) -> String {
    let mut codes: Vec<&str> = Vec::new();
    for error in errors {
        let code = error.pointer("/extensions/code").and_then(Value::as_str);
        if let Some(code) = code.filter(|code| {
            (1..=64).contains(&code.len())
                && code.starts_with(|c: char| c.is_ascii_uppercase())
                && code
                    .chars()
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
        }) {
            if !codes.contains(&code) && codes.len() < 3 {
                codes.push(code);
            }
        }
    }
    if codes.is_empty() {
        format!("HTTP {status}, no error code")
    } else {
        format!("HTTP {status}, codes {}", codes.join(", "))
    }
}

struct Linear {
    client: reqwest::Client,
    api_url: String,
    key: String,
}

impl Linear {
    /// One POST of `query`. A refused or expired key, a forbidden read, a rate
    /// limit and any other non-2xx answer are errors here; a GraphQL `errors`
    /// array is left to the caller as its status and codes. No message carries
    /// the key, a body or any text from the answer.
    async fn query(&self, what: &str, query: &str, variables: Value) -> Result<Answer> {
        let response = self
            .client
            .post(&self.api_url)
            .header("Authorization", &self.key)
            .header("Content-Type", "application/json")
            .header("Accept", "application/json")
            .header("User-Agent", format!("curie/{}", env!("CARGO_PKG_VERSION")))
            .json(&json!({"query": query, "variables": variables}))
            .send()
            .await
            .map_err(|error| {
                CliError::transient(format!(
                    "Linear call for {what} failed: {}; nothing was applied",
                    error.without_url()
                ))
                .with_fix("check --forge-url and the network, then rerun")
            })?;
        let status = response.status().as_u16();
        let retry_after = response
            .headers()
            .get("retry-after")
            .and_then(|value| value.to_str().ok())
            .filter(|value| value.chars().all(|c| c.is_ascii_digit()) && !value.is_empty())
            .map(str::to_string);
        let text = response.text().await.unwrap_or_default();
        let body: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
        let errors = body
            .get("errors")
            .and_then(Value::as_array)
            .filter(|errors| !errors.is_empty());
        let code = |wanted: &str| {
            errors.is_some_and(|errors| {
                errors
                    .iter()
                    .any(|error| error.pointer("/extensions/code") == Some(&json!(wanted)))
            })
        };
        if status == 401 || code("AUTHENTICATION_ERROR") {
            return Err(usage(
                format!("Linear refused the API key in --token-file (HTTP {status} for {what}): it is invalid, revoked or expired"),
                KEY_FIX,
            ));
        }
        if status == 403 {
            return Err(usage(
                format!("Linear answered HTTP 403 for {what}: the API key in --token-file may not read it"),
                "give the key the Read permission and access to the teams the factory serves, then rerun",
            ));
        }
        if status == 429 || code("RATELIMITED") {
            let wait = retry_after.map_or_else(
                || "a while".to_string(),
                |seconds| format!("{seconds} seconds"),
            );
            return Err(CliError::transient(format!(
                "Linear rate limited the API key for {what} (HTTP {status}); nothing was applied"
            ))
            .with_fix(format!("wait {wait} and rerun"))
            .into());
        }
        if !(200..300).contains(&status) && errors.is_none() {
            return Err(CliError::failure(format!(
                "Linear returned HTTP {status} for {what}; nothing was applied"
            ))
            .with_fix("check --forge-url names Linear's GraphQL endpoint and rerun")
            .into());
        }
        if let Some(errors) = errors {
            return Ok(Answer::Errors(error_summary(status, errors)));
        }
        match body.get("data") {
            Some(data) if data.is_object() => Ok(Answer::Data(data.clone())),
            _ => Err(CliError::failure(format!(
                "Linear's answer for {what} carries no data; nothing was applied"
            ))
            .with_fix("check --forge-url names Linear's GraphQL endpoint and rerun")
            .into()),
        }
    }
}

fn partial(what: &str, field: &str) -> anyhow::Error {
    CliError::failure(format!(
        "Linear's answer for {what} lacks a valid {field}; nothing was applied"
    ))
    .with_fix("rerun; if it persists, check --forge-url names Linear's GraphQL endpoint")
    .into()
}

fn text<'a>(data: &'a Value, pointer: &str) -> Option<&'a str> {
    data.pointer(pointer).and_then(Value::as_str)
}

/// What the preflight learned about the key's user and workspace.
struct Workspace {
    mention: String,
    scope_id: String,
    url_key: String,
}

async fn read_workspace(linear: &Linear) -> Result<Workspace> {
    let what = "the factory user and workspace";
    let data = match linear.query(what, VIEWER_QUERY, json!({})).await? {
        Answer::Data(data) => data,
        Answer::Errors(summary) => {
            return Err(CliError::failure(format!(
                "Linear answered errors for {what} ({summary}); nothing was applied"
            ))
            .with_fix("give the API key the Read permission and rerun")
            .into())
        }
    };
    let mention = text(&data, "/viewer/id")
        .filter(|id| linear_id(id))
        .ok_or_else(|| partial(what, "viewer.id"))?;
    let scope_id = text(&data, "/organization/id")
        .filter(|id| linear_id(id))
        .ok_or_else(|| partial(what, "organization.id"))?;
    let key = text(&data, "/organization/urlKey")
        .filter(|key| url_key(key))
        .ok_or_else(|| partial(what, "organization.urlKey"))?;
    Ok(Workspace {
        mention: mention.to_string(),
        scope_id: scope_id.to_string(),
        url_key: key.to_string(),
    })
}

/// Refuses a start account that is the factory user, an app user, an
/// inactive user, or a user Linear cannot read.
async fn check_start_account(linear: &Linear, account: &str, factory_user: &str) -> Result<()> {
    let fix = "pass the Linear user id of an active person in the workspace, not the factory user or an app";
    if account == factory_user {
        return Err(usage(
            format!("--start-account {account} is the factory user the API key belongs to; it never starts its own work"),
            fix,
        ));
    }
    let what = format!("--start-account {account}");
    let variables = serde_json::Value::Object(serde_json::Map::from_iter([(
        "id".to_string(),
        serde_json::Value::from(account),
    )]));
    let user = match linear.query(&what, USER_QUERY, variables).await? {
        Answer::Data(data) => data,
        Answer::Errors(summary) => {
            return Err(usage(
                format!("{what}: Linear could not read the user ({summary})"),
                fix,
            ))
        }
    };
    if text(&user, "/user/id") != Some(account) {
        return Err(partial(&what, "user.id"));
    }
    let flag = |field: &str| {
        user.pointer(&format!("/user/{field}"))
            .and_then(Value::as_bool)
    };
    match (flag("app"), flag("active")) {
        (Some(true), _) => Err(usage(
            format!("{what} is an app user; only a person starts work"),
            fix,
        )),
        (Some(false), Some(false)) => Err(usage(
            format!("{what} is not active in the workspace (suspended or disabled)"),
            fix,
        )),
        (Some(false), Some(true)) => Ok(()),
        (None, _) => Err(partial(&what, "user.app")),
        (_, None) => Err(partial(&what, "user.active")),
    }
}

/// Validates the Linear flags and key against the workspace, then reads each
/// `--repo`'s GitHub id with `app`'s installation token. Runs after the
/// GitHub App preflight and before any cluster call. The plan names the
/// tracker as a new instance on `release`; the run resolves it against the
/// recorded values before planning, as for Jira.
pub async fn preflight(
    forge: &ForgeFlags,
    repos: &[String],
    app: &AppPreflight,
    release: &str,
) -> Result<TrackerPlan> {
    let flags = flags(forge)?;
    let key = read_key(&flags.token_file)?;
    let client = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(20))
        .build()
        .map_err(|err| CliError::failure(format!("could not build an HTTP client: {err}")))?;
    let linear = Linear {
        client,
        api_url: flags.api_url.clone(),
        key,
    };
    let workspace = read_workspace(&linear).await?;
    for account in &flags.accounts {
        check_start_account(&linear, account, &workspace.mention).await?;
    }
    let host = flags
        .parsed
        .host_str()
        .unwrap_or_default()
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_string();
    let port = flags.parsed.port_or_known_default().unwrap_or(443);
    let egress = forge_egress_entries(&host, &[port], resolve_host)?;
    let mut ids = Vec::with_capacity(repos.len());
    for repo in repos {
        let id = app.api.repository_id(&app.app, repo).await?;
        ids.push((repo.clone(), id.to_string()));
    }
    let tracker = tracker_value(
        release,
        &flags.api_url,
        &workspace.mention,
        &workspace.url_key,
        &egress,
    );
    let name = tracker["name"].as_str().unwrap_or_default().to_string();
    // The release's GitHub code host is found by identity when the run
    // resolves the tracker (`jira_cloud::bind_github_code_host`).
    let binding = binding_value(
        &name,
        &workspace.scope_id,
        crate::factory_intake::GITHUB_ENTRY,
        &ids,
        &StartAuthority::Accounts(flags.accounts),
    );
    Ok(new_tracker_plan(
        BindingTracker::Linear,
        tracker,
        binding,
        egress,
        flags.token_file,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn linear_ids_are_lowercase_uuids() {
        assert!(linear_id("00000000-0000-4000-8000-0000000000a1"));
        assert!(!linear_id("00000000-0000-4000-8000-0000000000A1"));
        assert!(!linear_id("00000000000040008000000000000000a1"));
        assert!(!linear_id("acme"));
    }

    #[test]
    fn linear_url_keys_follow_the_api_rule() {
        assert!(url_key("acme"));
        assert!(url_key("acme-labs_2"));
        assert!(!url_key("acme/other"));
        assert!(!url_key("-acme"));
        assert!(!url_key(""));
    }

    #[test]
    fn linear_endpoint_defaults_and_a_loopback_override_parse() {
        let forge = ForgeFlags {
            tracker: super::super::TrackerKind::Linear,
            token_file: Some(PathBuf::from("/never-read")),
            start_accounts: vec!["00000000-0000-4000-8000-0000000000A1".into()],
            ..ForgeFlags::default()
        };
        let parsed = flags(&forge).unwrap();
        assert_eq!(parsed.api_url, DEFAULT_API_URL);
        assert_eq!(parsed.accounts, ["00000000-0000-4000-8000-0000000000a1"]);
        let local = ForgeFlags {
            forge_url: Some("http://127.0.0.1:9/graphql/".into()),
            ..forge.clone()
        };
        assert_eq!(flags(&local).unwrap().api_url, "http://127.0.0.1:9/graphql");
        let remote_http = ForgeFlags {
            forge_url: Some("http://linear.example.com/graphql".into()),
            ..forge
        };
        assert!(flags(&remote_http).is_err());
    }

    #[test]
    fn linear_endpoint_errors_never_repeat_the_value() {
        for refused in [
            "http://user:placeholder-secret@linear.example.com/graphql",
            "https://user:placeholder-secret@linear.example.com/graphql",
            "https://user:placeholder-secret@linear.example.com:bad/graphql",
            "user:placeholder-secret@linear.example.com/graphql",
            "https://linear.example.com/graphql?key=placeholder-secret",
            "https://linear.example.com/graphql#placeholder-secret",
            "placeholder-secret",
        ] {
            let error = parse_url(refused).map(|_| ()).expect_err(refused);
            let shown = format!("{error:?}");
            assert!(shown.contains("--forge-url"), "{refused}: {shown}");
            assert!(!shown.contains("placeholder-secret"), "{refused}: {shown}");
        }
    }
}
