//! The check of a release's recorded Jira tracker and binding, found by
//! identity whatever their names (#4620), against the ones this run would
//! write (#4358). Both the install and the add agent paths run it before any
//! write.
//!
//! The two are compared as the api reads them, not as JSON: keys in the
//! snake_case the chart renders into `CURIE_FORGES`
//! (`curie.factory.snake` in charts/curie/templates/_helpers.tpl), the config
//! model's defaults applied (apps/api/src/curie_api/forges/config.py), and
//! its sets (allowlist accounts, review feedback accounts) unordered.

use anyhow::Result;
use serde_json::{Map, Value};

use super::TrackerPlan;
use crate::exit::CliError;
use crate::factory_quickstart::instance;
use crate::factory_quickstart::{BindingTracker, SecretUse};

/// `apiUrl` as the chart renders it: `api_url`. A `*Seconds` interval
/// becomes `*_s`, as the chart's rename does.
fn snake(key: &str) -> String {
    let mut out = String::new();
    for (i, c) in key.chars().enumerate() {
        if c.is_ascii_uppercase() {
            if i > 0 {
                out.push('_');
            }
            out.push(c.to_ascii_lowercase());
        } else {
            out.push(c);
        }
    }
    out.replace("interval_seconds", "interval_s")
}

/// `api_url` as a values key: `apiUrl`, for the refusal.
fn camel(key: &str) -> String {
    let mut parts = key.split('_');
    let mut out = parts.next().unwrap_or_default().to_string();
    for part in parts {
        let mut chars = part.chars();
        if let Some(first) = chars.next() {
            out.push(first.to_ascii_uppercase());
            out.extend(chars);
        }
    }
    out
}

/// A sorted, deduplicated array: a config set.
fn set(value: &Value) -> Value {
    let Some(items) = value.as_array() else {
        return value.clone();
    };
    let mut items = items.clone();
    items.sort_by_key(Value::to_string);
    items.dedup();
    Value::Array(items)
}

/// A number as the float the model holds, so `45` and `45.0` are one value.
fn number(value: &Value) -> Value {
    value
        .as_f64()
        .and_then(serde_json::Number::from_f64)
        .map_or_else(|| value.clone(), Value::Number)
}

/// `value` in snake_case with nulls dropped (an omitted optional), numbers as
/// floats, and an `*Id` as a string, as the chart renders it. The maps whose
/// keys are names (`components`, `reviewFeedbackAllowlist`) keep their keys.
fn snake_value(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut out = Map::new();
            for (key, child) in map {
                if child.is_null() {
                    continue;
                }
                let child = if key == "components" || key == "reviewFeedbackAllowlist" {
                    child.clone()
                } else if key.ends_with("Id") && child.is_number() {
                    // The chart's `curie.factory.str`: a whole float as an int.
                    let text = match child.as_f64() {
                        Some(f) if child.is_f64() && f.fract() == 0.0 => (f as i64).to_string(),
                        _ => child.to_string(),
                    };
                    Value::String(text)
                } else {
                    snake_value(child)
                };
                out.insert(snake(key), child);
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(items.iter().map(snake_value).collect()),
        Value::Number(_) => number(value),
        _ => value.clone(),
    }
}

/// Removes `key` from `map` when it holds the model's default.
fn drop_default(map: &mut Map<String, Value>, key: &str, default: Value) {
    if map.get(key) == Some(&default) {
        map.remove(key);
    }
}

fn empty_object() -> Value {
    Value::Object(Map::new())
}

/// The tracker the api would build from `value`. Its egress is left out: it
/// is resolved from the site at each preflight, and the recorded one is kept.
/// Its host and API base URL are compared as the instance identity compares
/// them (#4620): the host trimmed and lowercased, the URL trimmed and without
/// a trailing `/`, so a recorded `https://<site>/` is the planned
/// `https://<site>`. A site root and the API gateway stay different URLs.
fn effective_tracker(value: &Value) -> Map<String, Value> {
    let Value::Object(mut map) = snake_value(value) else {
        return Map::new();
    };
    map.remove("egress");
    if let Some(Value::String(api_url)) = map.get_mut("api_url") {
        *api_url = instance::normalized_api_url(api_url);
    }
    if let Some(Value::String(host)) = map.get_mut("host") {
        *host = host.trim().to_ascii_lowercase();
    }
    drop_default(&mut map, "poll_interval_s", number(&Value::from(45)));
    if let Some(Value::Object(credential)) = map.get_mut("credential") {
        drop_default(credential, "never_expires", Value::Bool(false));
    }
    map
}

/// The binding the api would build from `value`.
fn effective_binding(value: &Value) -> Map<String, Value> {
    let Value::Object(mut map) = snake_value(value) else {
        return Map::new();
    };
    if let Some(Value::Array(repos)) = map.get_mut("repos") {
        for repo in repos.iter_mut().filter_map(Value::as_object_mut) {
            if let Some(Value::Object(ci)) = repo.get_mut("ci") {
                drop_default(ci, "metadata_rerun_keys", Value::Array(Vec::new()));
            }
            drop_default(repo, "ci", empty_object());
            drop_default(repo, "bases", Value::Array(Vec::new()));
        }
    }
    if let Some(Value::Object(authority)) = map.get_mut("start_authority") {
        if let Some(accounts) = authority.get_mut("accounts") {
            *accounts = set(accounts);
        }
    }
    drop_default(
        &mut map,
        "start_authority",
        serde_json::json!({"type": "write_check"}),
    );
    if let Some(Value::Object(allowlist)) = map.get_mut("review_feedback_allowlist") {
        for accounts in allowlist.values_mut() {
            *accounts = set(accounts);
        }
    }
    drop_default(&mut map, "review_feedback_allowlist", empty_object());
    drop_default(&mut map, "components", empty_object());
    map
}

/// Builds the effective tracker or binding from its values entry.
type Effective = fn(&Value) -> Map<String, Value>;

/// True when `planned` matches `recorded`. A `<...>` string in the plan is a
/// `--dry-run` placeholder for a value only the preflight reads, and matches
/// any recorded value.
fn matches(planned: &Value, recorded: &Value) -> bool {
    match (planned, recorded) {
        (Value::String(text), _) if text.starts_with('<') && text.ends_with('>') => true,
        (Value::Array(planned), Value::Array(recorded)) => {
            planned.len() == recorded.len()
                && planned.iter().zip(recorded).all(|(p, r)| matches(p, r))
        }
        (Value::Object(planned), Value::Object(recorded)) => {
            planned.len() == recorded.len()
                && planned
                    .iter()
                    .all(|(key, p)| recorded.get(key).is_some_and(|r| matches(p, r)))
        }
        _ => planned == recorded,
    }
}

/// One site or workspace has one binding. A second repository is added by
/// hand, not by rerunning quickstart with flags that would rewrite
/// `defaultRepo`.
fn hand_written_alias_fix(kind: BindingTracker) -> String {
    let site = match kind {
        BindingTracker::Jira => "one Jira site",
        BindingTracker::Linear => "one Linear workspace",
    };
    format!(
        "{site} has one binding; extend the existing binding by hand as docs/guides/dark-factory-quickstart.md#writing-the-values-by-hand describes, adding a repo alias and keeping `defaultRepo`; put a `repo:<alias>` label on the ticket; then bind the agent with `curie cluster surfaces <agent> --add {}=<binding> --label <label>`",
        kind.surface()
    )
}

/// The flags that set each compared field, for the refusal's fix.
fn field_flags(kind: BindingTracker, field: &str) -> &'static str {
    match (kind, field) {
        (_, "host" | "api_url") => "--forge-url",
        (BindingTracker::Jira, "tracker_scope_id") => "--forge-url",
        (BindingTracker::Jira, "credential") => "--forge-username",
        (BindingTracker::Jira, "mention") => {
            "--forge-username and --token-file (the factory account)"
        }
        (BindingTracker::Linear, "tracker_scope_id" | "workspace_url_key") => {
            "--token-file (the key's workspace)"
        }
        (BindingTracker::Linear, "credential" | "mention") => {
            "--token-file (the factory user's key)"
        }
        (_, "repos" | "default_repo") => "--repo",
        (BindingTracker::Jira, "start_authority") => "--start-account or --start-group",
        (BindingTracker::Linear, "start_authority") => "--start-account",
        (BindingTracker::Jira, _) => "the Jira flags",
        (BindingTracker::Linear, _) => "the Linear flags",
    }
}

/// A recorded Jira or Linear tracker and binding serve every agent bound to
/// them, so one that differs from what this run would write is refused
/// rather than rewritten. Returns whether to write: false when both are
/// recorded and match and the Secret is reused, true otherwise.
pub(in crate::factory_quickstart) fn check_recorded(
    plan: &TrackerPlan,
    release: &str,
) -> Result<bool> {
    let compared: [(&str, &Value, Option<&Value>, Effective); 2] = [
        (
            "trackers",
            &plan.tracker,
            plan.recorded_tracker.as_ref(),
            effective_tracker,
        ),
        (
            "bindings",
            &plan.binding,
            plan.recorded_binding.as_ref(),
            effective_binding,
        ),
    ];
    for (list, planned, recorded, effective) in compared {
        let Some(recorded) = recorded else {
            continue;
        };
        let name = recorded
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let (planned, recorded) = (effective(planned), effective(recorded));
        let mut fields: Vec<&String> = planned.keys().chain(recorded.keys()).collect();
        fields.sort();
        fields.dedup();
        let differing =
            fields
                .into_iter()
                .find(|field| !match (planned.get(*field), recorded.get(*field)) {
                    (Some(p), Some(r)) => matches(p, r),
                    (None, None) => true,
                    _ => false,
                });
        if let Some(field) = differing {
            let shown = |value: Option<&Value>| {
                value.map_or_else(|| "the default".to_string(), Value::to_string)
            };
            let key = camel(field);
            let entry = list.trim_end_matches('s');
            let title = plan.kind.title();
            let fix = if list == "bindings" && (field == "default_repo" || field == "repos") {
                hand_written_alias_fix(plan.kind)
            } else {
                format!(
                    "rerun with {} matching factory.{list}[{name}].{key}, or change that entry on the release with helm for every {title} agent as docs/guides/dark-factory-quickstart.md shows, then rerun",
                    field_flags(plan.kind, field)
                )
            };
            return Err(CliError::usage(format!(
                "release {release} already has a {title} {entry} `{name}` that other agents serve, and its {key} is {} where this run would write {}; the conflicting {entry} was refused before any write",
                shown(recorded.get(field)),
                shown(planned.get(field)),
            ))
            .with_fix(fix)
            .into());
        }
    }
    Ok(plan.recorded_tracker.is_none()
        || plan.recorded_binding.is_none()
        || plan.secret == SecretUse::Create)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn recorded_site_plan(recorded_api: &str, planned_api: &str) -> TrackerPlan {
        let tracker = |api: &str| {
            serde_json::json!({"name": "operator-jira-site", "kind": "jira_cloud",
                "host": "acme.atlassian.net", "apiUrl": api, "label": "curie-factory",
                "mention": "bot", "credential": {"type": "static_token",
                "username": "bot@example.com", "existingSecret": "curie-jira-token",
                "existingSecretKey": "token"}})
        };
        let binding = serde_json::json!({"name": "operator-jira-binding",
            "tracker": "operator-jira-site", "trackerScopeId": "cloud-1"});
        let mut plan = super::super::new_tracker_plan(
            crate::factory_quickstart::BindingTracker::Jira,
            tracker(planned_api),
            binding.clone(),
            Vec::new(),
            std::path::PathBuf::from("/never-read"),
        );
        plan.recorded_tracker = Some(tracker(recorded_api));
        plan.recorded_binding = Some(binding);
        plan.secret = SecretUse::Reuse;
        plan
    }

    #[test]
    fn a_recorded_trailing_slash_site_url_is_the_planned_site() {
        let plan = recorded_site_plan("https://acme.atlassian.net/", "https://acme.atlassian.net");
        assert!(!check_recorded(&plan, "acme").unwrap(), "nothing to write");
        let plan = recorded_site_plan("https://acme.atlassian.net", "https://acme.atlassian.net/");
        assert!(!check_recorded(&plan, "acme").unwrap());
    }

    #[test]
    fn a_site_root_against_the_api_gateway_of_that_site_still_conflicts() {
        let plan = recorded_site_plan(
            "https://acme.atlassian.net/",
            "https://acme.atlassian.net/ex/jira/cloud-1",
        );
        let text = format!("{:#}", check_recorded(&plan, "acme").unwrap_err());
        assert!(text.contains("its apiUrl is"), "{text}");
        assert!(text.contains("/ex/jira/cloud-1"), "{text}");
    }

    #[test]
    fn keys_follow_the_chart_rename_both_ways() {
        assert_eq!(snake("apiUrl"), "api_url");
        assert_eq!(snake("pollIntervalS"), "poll_interval_s");
        assert_eq!(snake("pollIntervalSeconds"), "poll_interval_s");
        assert_eq!(camel("tracker_scope_id"), "trackerScopeId");
        assert_eq!(camel("poll_interval_s"), "pollIntervalS");
    }

    /// #4751: a second repository on an existing Jira binding is the hand
    /// written alias route, not a flag rerun. A tracker field mismatch stays
    /// on the flag matching fix.
    #[test]
    fn binding_default_repo_conflict_names_the_hand_route() {
        let mut plan =
            recorded_site_plan("https://acme.atlassian.net", "https://acme.atlassian.net");
        plan.binding["defaultRepo"] = serde_json::json!("widgets");
        plan.recorded_binding.as_mut().unwrap()["defaultRepo"] = serde_json::json!("gears");
        let err = check_recorded(&plan, "acme").unwrap_err();
        let cli = err.downcast_ref::<CliError>().expect("a usage error");
        assert_eq!(cli.class.code(), 2, "{err:#}");
        let fix = cli.fix.as_deref().unwrap_or("");
        assert!(
            fix.contains("docs/guides/dark-factory-quickstart.md#writing-the-values-by-hand"),
            "{fix}"
        );
        assert!(fix.contains("repo:<alias>"), "{fix}");
        assert!(fix.contains("curie cluster surfaces"), "{fix}");

        let plan = recorded_site_plan(
            "https://acme.atlassian.net/",
            "https://acme.atlassian.net/ex/jira/cloud-1",
        );
        let err = check_recorded(&plan, "acme").unwrap_err();
        let cli = err.downcast_ref::<CliError>().expect("a usage error");
        assert_eq!(cli.class.code(), 2, "{err:#}");
        let fix = cli.fix.as_deref().unwrap_or("");
        assert!(
            fix.contains("--forge-url"),
            "a tracker conflict keeps the flag matching fix: {fix}"
        );
        assert!(
            !fix.contains("writing-the-values-by-hand"),
            "a tracker conflict does not name the hand route: {fix}"
        );
    }
}
