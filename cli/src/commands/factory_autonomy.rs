//! `<tier> factory-autonomy`: read or change one factory's autonomy policy
//! (ADR 0299).
//!
//! The policy is one versioned record per factory agent: a factory default
//! level and, for each enrolled CI workflow, an override (`inherit` or an
//! explicit level). The platform API owns it under
//! `/agents/{agent_id}/factory-autonomy`; this verb is its CLI twin of the
//! console's Factory autonomy panel.
//!
//! Every write is a compare-and-set on the policy `version`. With
//! `--expected-version` the CLI sends that number; without it the CLI reads
//! the policy first and sends the version it read, and the server still
//! compares, so a change made between the read and the write is refused
//! rather than overwritten.
//!
//! Exit codes. Besides 0 success, 1 failure, 2 usage and 3 transient, a
//! stale write exits with the shared [`crate::exit::ExitClass::Conflict`]
//! (5). The refusal is not an error payload: the verb still emits its one
//! typed result (the `conflict` branch of
//! `cli/schema/factory-autonomy.schema.json`), naming the current version and
//! value and the command to retry, and then exits 5. An agent branches on 5
//! to reread and decide, which it must not do on a plain 1.

use super::*;

use serde::ser::Serializer;
use serde_json::{json, Map, Value};

/// The API's largest `expected_version` (a Postgres integer).
pub const FACTORY_AUTONOMY_MAX_VERSION: i64 = 2_147_483_647;

/// The level names, indexed by level. The API serves the display names and
/// descriptions; these are only the spellings `--default` and `--override`
/// accept.
pub const AUTONOMY_LEVEL_NAMES: [&str; 5] =
    ["off", "supervised", "guided", "trusted", "autonomous"];

const LEVEL_HELP: &str = "off, supervised, guided, trusted, autonomous, or 0 to 4";

/// Parse a factory default level: a name or a number from 0 to 4.
///
/// Used as the clap value parser for `--default`, so junk is a usage error
/// before any request.
pub fn parse_autonomy_level(raw: &str) -> std::result::Result<u8, String> {
    let value = raw.trim().to_ascii_lowercase();
    if value == "inherit" {
        return Err(
            "the factory default has no inherit; choose a level: off, supervised, guided, \
             trusted, autonomous, or 0 to 4"
                .to_string(),
        );
    }
    if let Some(index) = AUTONOMY_LEVEL_NAMES.iter().position(|name| *name == value) {
        return Ok(index as u8);
    }
    match value.parse::<u8>() {
        Ok(level) if level <= 4 => Ok(level),
        _ => Err(format!(
            "{raw:?} is not an autonomy level; expected {LEVEL_HELP}"
        )),
    }
}

/// A workflow override: follow the factory default, or an explicit level.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AutonomyOverride {
    Inherit,
    Level(u8),
}

impl Serialize for AutonomyOverride {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        match self {
            AutonomyOverride::Inherit => serializer.serialize_str("inherit"),
            AutonomyOverride::Level(level) => serializer.serialize_u8(*level),
        }
    }
}

impl AutonomyOverride {
    /// The spelling `--override` accepts for this value.
    pub fn flag_value(self) -> String {
        match self {
            AutonomyOverride::Inherit => "inherit".to_string(),
            AutonomyOverride::Level(level) => {
                AUTONOMY_LEVEL_NAMES[usize::from(level.min(4))].to_string()
            }
        }
    }
}

/// Parse a workflow override: `inherit`, a level name, or a number from 0 to 4.
///
/// Used as the clap value parser for `--override`.
pub fn parse_autonomy_override(raw: &str) -> std::result::Result<AutonomyOverride, String> {
    if raw.trim().eq_ignore_ascii_case("inherit") {
        return Ok(AutonomyOverride::Inherit);
    }
    parse_autonomy_level(raw)
        .map(AutonomyOverride::Level)
        .map_err(|_| format!("{raw:?} is not an override; expected inherit, {LEVEL_HELP}"))
}

/// A repository by its immutable identity. The path never decides identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AutonomyRepositoryIdentity {
    pub kind: String,
    pub host: String,
    pub project_id: String,
}

/// The one thing this invocation reads or changes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FactoryAutonomyChange {
    Inspect,
    Default {
        level: u8,
    },
    Override {
        repository: AutonomyRepositoryIdentity,
        workflow_id: i64,
        value: AutonomyOverride,
    },
    Enroll {
        repository: AutonomyRepositoryIdentity,
        path: String,
        workflow_id: i64,
    },
}

/// The raw change flags, as clap parsed them.
#[derive(Debug, Clone, Default)]
pub struct FactoryAutonomyFlags {
    pub default_level: Option<u8>,
    pub override_level: Option<AutonomyOverride>,
    pub enroll: bool,
    pub workflow_id: Option<i64>,
    pub repository_kind: Option<String>,
    pub repository_host: Option<String>,
    pub repository_id: Option<String>,
    pub repository_path: Option<String>,
    pub expected_version: Option<i64>,
}

fn required_text(value: Option<String>, flag: &str) -> Result<String> {
    let value = value.unwrap_or_default();
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(crate::exit::usage(format!("{flag} must not be blank")));
    }
    Ok(trimmed.to_string())
}

impl FactoryAutonomyChange {
    /// Resolve the flags into one change, plus the explicit expected version.
    ///
    /// clap already refuses conflicting flags; this repeats the rules as
    /// usage errors so the handler never sees a half-specified change, and
    /// refuses blank repository identity values clap cannot see.
    pub fn resolve(flags: FactoryAutonomyFlags) -> Result<(Self, Option<i64>)> {
        let FactoryAutonomyFlags {
            default_level,
            override_level,
            enroll,
            workflow_id,
            repository_kind,
            repository_host,
            repository_id,
            repository_path,
            expected_version,
        } = flags;
        let workflow_flags = workflow_id.is_some()
            || repository_kind.is_some()
            || repository_host.is_some()
            || repository_id.is_some();
        let change_count = usize::from(default_level.is_some())
            + usize::from(override_level.is_some())
            + usize::from(enroll);
        if change_count > 1 {
            return Err(crate::exit::usage(
                "pass one change at a time: --default, --override or --enroll",
            ));
        }
        if let Some(version) = expected_version {
            if !(0..=FACTORY_AUTONOMY_MAX_VERSION).contains(&version) {
                return Err(crate::exit::usage(format!(
                    "--expected-version must be from 0 to {FACTORY_AUTONOMY_MAX_VERSION}"
                )));
            }
            if default_level.is_none() && override_level.is_none() {
                return Err(crate::exit::usage(
                    "--expected-version applies only to --default or --override",
                ));
            }
        }
        if repository_path.is_some() && !enroll {
            return Err(crate::exit::usage(
                "--repository-path applies only to --enroll",
            ));
        }
        if let Some(level) = default_level {
            if workflow_flags {
                return Err(crate::exit::usage(
                    "--default sets the factory default; the workflow and repository flags \
                     apply only to --override or --enroll",
                ));
            }
            if level > 4 {
                return Err(crate::exit::usage(format!(
                    "--default must be {LEVEL_HELP}"
                )));
            }
            return Ok((Self::Default { level }, expected_version));
        }
        if override_level.is_none() && !enroll {
            if workflow_flags {
                return Err(crate::exit::usage(
                    "the workflow and repository flags need --override or --enroll",
                ));
            }
            return Ok((Self::Inspect, None));
        }
        let Some(workflow_id) = workflow_id else {
            return Err(crate::exit::usage("--workflow-id is required"));
        };
        if workflow_id < 1 {
            return Err(crate::exit::usage(
                "--workflow-id must be a positive number",
            ));
        }
        let repository = AutonomyRepositoryIdentity {
            kind: required_text(repository_kind, "--repository-kind")?,
            host: required_text(repository_host, "--repository-host")?,
            project_id: required_text(repository_id, "--repository-id")?,
        };
        if let Some(value) = override_level {
            if matches!(value, AutonomyOverride::Level(level) if level > 4) {
                return Err(crate::exit::usage(format!(
                    "--override must be inherit, {LEVEL_HELP}"
                )));
            }
            return Ok((
                Self::Override {
                    repository,
                    workflow_id,
                    value,
                },
                expected_version,
            ));
        }
        let path = required_text(repository_path, "--repository-path")?;
        Ok((
            Self::Enroll {
                repository,
                path,
                workflow_id,
            },
            None,
        ))
    }

    /// The `action` token in the JSON result.
    pub fn action(&self) -> &'static str {
        match self {
            Self::Inspect => "read",
            Self::Default { .. } => "set_default",
            Self::Override { .. } => "set_override",
            Self::Enroll { .. } => "enroll",
        }
    }

    /// Whether the write is a compare-and-set that carries `expected_version`.
    pub fn is_versioned(&self) -> bool {
        matches!(self, Self::Default { .. } | Self::Override { .. })
    }
}

/// One request this verb sends (or, under `--dry-run`, would send).
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct AutonomyRequest {
    pub method: String,
    pub path: String,
    pub body: Value,
}

impl AutonomyRequest {
    /// The `expected_version` the body carries, if it is a compare-and-set.
    pub fn expected_version(&self) -> Option<i64> {
        self.body.get("expected_version").and_then(Value::as_i64)
    }
}

/// The request for a change, or `None` when the invocation only reads.
///
/// `expected_version` is the version the write is based on; an enrollment
/// carries none.
pub fn factory_autonomy_request(
    agent_id: &str,
    change: &FactoryAutonomyChange,
    expected_version: i64,
) -> Option<AutonomyRequest> {
    let base = format!("/agents/{agent_id}/factory-autonomy");
    let (method, path, body) = match change {
        FactoryAutonomyChange::Inspect => return None,
        FactoryAutonomyChange::Default { level } => (
            "PUT",
            format!("{base}/default"),
            json!({"level": level, "expected_version": expected_version}),
        ),
        FactoryAutonomyChange::Override {
            repository,
            workflow_id,
            value,
        } => (
            "PUT",
            format!("{base}/workflow"),
            json!({
                "repository": repository,
                "workflow_id": workflow_id,
                "override": value,
                "expected_version": expected_version,
            }),
        ),
        FactoryAutonomyChange::Enroll {
            repository,
            path,
            workflow_id,
        } => (
            "POST",
            format!("{base}/workflows"),
            json!({
                "repository": {
                    "kind": repository.kind,
                    "host": repository.host,
                    "project_id": repository.project_id,
                    "path": path,
                },
                "workflow_id": workflow_id,
            }),
        ),
    };
    Some(AutonomyRequest {
        method: method.to_string(),
        path,
        body,
    })
}

// ---------------------------------------------------------------------------
// The readback, as the API answers it.
// ---------------------------------------------------------------------------

/// Who made a change.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AutonomyActor {
    pub id: String,
    pub login: String,
}

/// The factory default level and who last set it. `updated_by` is `None`
/// until a person sets the default itself.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AutonomyDefault {
    pub level: u8,
    pub updated_by: Option<AutonomyActor>,
    pub updated_at: Option<String>,
}

/// An enrolled workflow's repository; `path` is for display only.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AutonomyRepository {
    pub kind: String,
    pub host: String,
    pub project_id: String,
    pub path: String,
}

/// The level that applies to a workflow and where it comes from
/// (`default` or `override`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AutonomyEffective {
    pub level: u8,
    pub source: String,
}

/// One enrolled CI workflow.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AutonomyWorkflow {
    pub repository: AutonomyRepository,
    pub workflow_id: i64,
    #[serde(rename = "override")]
    pub override_value: AutonomyOverride,
    pub effective: AutonomyEffective,
    pub enrolled_at: String,
    pub updated_by: AutonomyActor,
    pub updated_at: String,
}

/// A level's display name and plain-language meaning, as the API serves it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AutonomyLevelInfo {
    pub level: u8,
    pub name: String,
    pub description: String,
}

/// A factory's whole autonomy policy (`GET /agents/{id}/factory-autonomy`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AutonomyPolicy {
    pub version: i64,
    pub default: AutonomyDefault,
    pub workflows: Vec<AutonomyWorkflow>,
    pub levels: Vec<AutonomyLevelInfo>,
    pub always_ask: String,
}

fn field<'a>(object: &'a Map<String, Value>, key: &str, at: &str) -> Result<&'a Value> {
    object
        .get(key)
        .ok_or_else(|| anyhow::anyhow!("the readback has no `{at}.{key}`"))
}

fn object_at<'a>(value: &'a Value, at: &str) -> Result<&'a Map<String, Value>> {
    value
        .as_object()
        .ok_or_else(|| anyhow::anyhow!("`{at}` is not an object"))
}

fn text_at(object: &Map<String, Value>, key: &str, at: &str) -> Result<String> {
    field(object, key, at)?
        .as_str()
        .map(str::to_string)
        .ok_or_else(|| anyhow::anyhow!("`{at}.{key}` is not a string"))
}

fn int_at(object: &Map<String, Value>, key: &str, at: &str) -> Result<i64> {
    field(object, key, at)?
        .as_i64()
        .ok_or_else(|| anyhow::anyhow!("`{at}.{key}` is not an integer"))
}

fn level_at(object: &Map<String, Value>, key: &str, at: &str) -> Result<u8> {
    let level = int_at(object, key, at)?;
    u8::try_from(level)
        .ok()
        .filter(|level| *level <= 4)
        .ok_or_else(|| anyhow::anyhow!("`{at}.{key}` is {level}, not a level from 0 to 4"))
}

fn actor_at(value: &Value, at: &str) -> Result<AutonomyActor> {
    let object = object_at(value, at)?;
    Ok(AutonomyActor {
        id: text_at(object, "id", at)?,
        login: text_at(object, "login", at)?,
    })
}

fn optional_text_at(object: &Map<String, Value>, key: &str, at: &str) -> Result<Option<String>> {
    match field(object, key, at)? {
        Value::Null => Ok(None),
        Value::String(text) => Ok(Some(text.clone())),
        _ => bail!("`{at}.{key}` is neither a string nor null"),
    }
}

impl AutonomyPolicy {
    /// Read the API's readback, refusing any shape this CLI cannot render.
    pub fn from_value(value: &Value) -> Result<Self> {
        Self::parse(value).context(
            "the platform API answered a factory autonomy readback this CLI cannot read; \
             the CLI and the release may be different versions",
        )
    }

    fn parse(value: &Value) -> Result<Self> {
        let root = object_at(value, "policy")?;
        let default_value = field(root, "default", "policy")?;
        let default_object = object_at(default_value, "policy.default")?;
        let default = AutonomyDefault {
            level: level_at(default_object, "level", "policy.default")?,
            updated_by: match field(default_object, "updated_by", "policy.default")? {
                Value::Null => None,
                actor => Some(actor_at(actor, "policy.default.updated_by")?),
            },
            updated_at: optional_text_at(default_object, "updated_at", "policy.default")?,
        };
        let mut workflows = Vec::new();
        let raw_workflows = field(root, "workflows", "policy")?
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("`policy.workflows` is not a list"))?;
        for (index, raw) in raw_workflows.iter().enumerate() {
            let at = format!("policy.workflows[{index}]");
            let object = object_at(raw, &at)?;
            let repository_at = format!("{at}.repository");
            let repository = object_at(field(object, "repository", &at)?, &repository_at)?;
            let override_value = match field(object, "override", &at)? {
                Value::String(text) if text == "inherit" => AutonomyOverride::Inherit,
                _ => AutonomyOverride::Level(level_at(object, "override", &at)?),
            };
            let effective_at = format!("{at}.effective");
            let effective = object_at(field(object, "effective", &at)?, &effective_at)?;
            workflows.push(AutonomyWorkflow {
                repository: AutonomyRepository {
                    kind: text_at(repository, "kind", &repository_at)?,
                    host: text_at(repository, "host", &repository_at)?,
                    project_id: text_at(repository, "project_id", &repository_at)?,
                    path: text_at(repository, "path", &repository_at)?,
                },
                workflow_id: int_at(object, "workflow_id", &at)?,
                override_value,
                effective: AutonomyEffective {
                    level: level_at(effective, "level", &effective_at)?,
                    source: text_at(effective, "source", &effective_at)?,
                },
                enrolled_at: text_at(object, "enrolled_at", &at)?,
                updated_by: actor_at(
                    field(object, "updated_by", &at)?,
                    &format!("{at}.updated_by"),
                )?,
                updated_at: text_at(object, "updated_at", &at)?,
            });
        }
        let mut levels = Vec::new();
        let raw_levels = field(root, "levels", "policy")?
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("`policy.levels` is not a list"))?;
        for (index, raw) in raw_levels.iter().enumerate() {
            let at = format!("policy.levels[{index}]");
            let object = object_at(raw, &at)?;
            levels.push(AutonomyLevelInfo {
                level: level_at(object, "level", &at)?,
                name: text_at(object, "name", &at)?,
                description: text_at(object, "description", &at)?,
            });
        }
        Ok(Self {
            version: int_at(root, "version", "policy")?,
            default,
            workflows,
            levels,
            always_ask: text_at(root, "always_ask", "policy")?,
        })
    }

    /// The display name of `level`, from the API's level list.
    pub fn level_name(&self, level: u8) -> String {
        self.levels
            .iter()
            .find(|info| info.level == level)
            .map(|info| info.name.clone())
            .unwrap_or_else(|| AUTONOMY_LEVEL_NAMES[usize::from(level.min(4))].to_string())
    }

    /// `Name (n)`, the form every human line uses.
    pub fn level_label(&self, level: u8) -> String {
        format!("{} ({level})", self.level_name(level))
    }

    fn level_description(&self, level: u8) -> Option<&str> {
        self.levels
            .iter()
            .find(|info| info.level == level)
            .map(|info| info.description.as_str())
    }

    /// The enrolled workflow with this identity, if any.
    pub fn workflow(
        &self,
        repository: &AutonomyRepositoryIdentity,
        workflow_id: i64,
    ) -> Option<&AutonomyWorkflow> {
        self.workflows.iter().find(|workflow| {
            workflow.workflow_id == workflow_id
                && workflow.repository.kind == repository.kind
                && workflow.repository.host == repository.host
                && workflow.repository.project_id == repository.project_id
        })
    }
}

// ---------------------------------------------------------------------------
// The result.
// ---------------------------------------------------------------------------

/// What every result carries: the tier (for the commands it prints), the
/// agent id and the policy as the API last answered it.
#[derive(Debug, Clone)]
pub struct AutonomyContext {
    pub tier: &'static str,
    pub agent_id: String,
    pub policy: AutonomyPolicy,
    /// The connection flags the caller set, shell-quoted, so a printed retry
    /// reaches the same installation. Never holds a key.
    pub connection: Vec<String>,
}

/// Output of `<tier> factory-autonomy`.
#[derive(Debug)]
pub enum FactoryAutonomyOutput {
    /// No change flag: the policy as read.
    Read(AutonomyContext),
    /// `--dry-run`: the request that would be sent (none for a read) and the
    /// current policy. Nothing was written.
    DryRun {
        context: AutonomyContext,
        change: FactoryAutonomyChange,
        request: Option<AutonomyRequest>,
    },
    /// A write the API accepted. `changed` is false when the API answered
    /// that nothing moved (the value was already set, or the workflow was
    /// already enrolled).
    Written {
        context: AutonomyContext,
        change: FactoryAutonomyChange,
        request: AutonomyRequest,
        changed: bool,
    },
    /// A stale write (`409 policy_version_conflict`): nothing was written.
    /// The policy is the current one from the refusal. Exits
    /// [`crate::exit::ExitClass::Conflict`].
    Conflict {
        context: AutonomyContext,
        change: FactoryAutonomyChange,
        request: AutonomyRequest,
    },
}

impl FactoryAutonomyOutput {
    /// The exit class this result demands, when it is not success.
    pub fn exit_class(&self) -> Option<crate::exit::ExitClass> {
        matches!(self, Self::Conflict { .. }).then_some(crate::exit::ExitClass::Conflict)
    }

    fn context(&self) -> &AutonomyContext {
        match self {
            Self::Read(context)
            | Self::DryRun { context, .. }
            | Self::Written { context, .. }
            | Self::Conflict { context, .. } => context,
        }
    }
}

/// The current value of the setting `change` targets, for the conflict
/// report: the default level, or the workflow's override (`null` when that
/// workflow is no longer enrolled).
fn current_value(change: &FactoryAutonomyChange, policy: &AutonomyPolicy) -> Value {
    match change {
        FactoryAutonomyChange::Override {
            repository,
            workflow_id,
            ..
        } => policy
            .workflow(repository, *workflow_id)
            .map(|workflow| json!(workflow.override_value))
            .unwrap_or(Value::Null),
        _ => json!(policy.default.level),
    }
}

fn current_value_line(change: &FactoryAutonomyChange, policy: &AutonomyPolicy) -> String {
    match change {
        FactoryAutonomyChange::Override {
            repository,
            workflow_id,
            ..
        } => match policy.workflow(repository, *workflow_id) {
            Some(workflow) => format!(
                "Current value: workflow {} {}",
                workflow_label(workflow),
                effective_phrase(policy, workflow)
            ),
            None => format!("Current value: workflow {workflow_id} is no longer enrolled"),
        },
        _ => format!(
            "Current value: factory default {}",
            policy.level_label(policy.default.level)
        ),
    }
}

/// The command that repeats `change` against `version`, keeping the
/// `connection` flags (already shell-quoted) the caller selected.
pub fn factory_autonomy_retry_command(
    tier: &str,
    agent_id: &str,
    connection: &[String],
    change: &FactoryAutonomyChange,
    version: i64,
) -> String {
    let quote = crate::ops::shell_quote;
    let mut words = vec![
        "curie".to_string(),
        tier.to_string(),
        "factory-autonomy".to_string(),
        "--agent".to_string(),
        quote(agent_id),
    ];
    words.extend(connection.iter().cloned());
    match change {
        FactoryAutonomyChange::Inspect => {}
        FactoryAutonomyChange::Default { level } => {
            words.push("--default".to_string());
            words.push(AUTONOMY_LEVEL_NAMES[usize::from(*level).min(4)].to_string());
            words.push(format!("--expected-version {version}"));
        }
        FactoryAutonomyChange::Override {
            repository,
            workflow_id,
            value,
        } => {
            words.push(format!("--repository-kind {}", quote(&repository.kind)));
            words.push(format!("--repository-host {}", quote(&repository.host)));
            words.push(format!("--repository-id {}", quote(&repository.project_id)));
            words.push(format!("--workflow-id {workflow_id}"));
            words.push(format!("--override {}", value.flag_value()));
            words.push(format!("--expected-version {version}"));
        }
        FactoryAutonomyChange::Enroll {
            repository,
            path,
            workflow_id,
        } => {
            words.push("--enroll".to_string());
            words.push(format!("--repository-kind {}", quote(&repository.kind)));
            words.push(format!("--repository-host {}", quote(&repository.host)));
            words.push(format!("--repository-id {}", quote(&repository.project_id)));
            words.push(format!("--repository-path {}", quote(path)));
            words.push(format!("--workflow-id {workflow_id}"));
        }
    }
    words.join(" ")
}

fn workflow_label(workflow: &AutonomyWorkflow) -> String {
    format!(
        "{} #{} ({} {}, project {})",
        workflow.repository.path,
        workflow.workflow_id,
        workflow.repository.kind,
        workflow.repository.host,
        workflow.repository.project_id
    )
}

fn effective_phrase(policy: &AutonomyPolicy, workflow: &AutonomyWorkflow) -> String {
    match workflow.override_value {
        AutonomyOverride::Inherit => format!(
            "inherits {} from the factory default",
            policy.level_label(workflow.effective.level)
        ),
        AutonomyOverride::Level(level) => {
            format!(
                "is set to {} (explicit override)",
                policy.level_label(level)
            )
        }
    }
}

/// The human view of a policy, one line per entry. Pure so the wording is
/// assertable.
pub fn factory_autonomy_policy_lines(
    tier: &str,
    agent_id: &str,
    policy: &AutonomyPolicy,
) -> Vec<String> {
    let mut lines = vec![format!(
        "Factory autonomy for agent {agent_id} (policy version {})",
        policy.version
    )];
    let default = &policy.default;
    let who = match (&default.updated_by, &default.updated_at) {
        (Some(actor), Some(at)) => format!("set by {} at {at}", actor.login),
        (Some(actor), None) => format!("set by {}", actor.login),
        _ => "never set; this is the starting level".to_string(),
    };
    lines.push(format!(
        "Factory default: {}, {who}",
        policy.level_label(default.level)
    ));
    if let Some(description) = policy.level_description(default.level) {
        lines.push(format!("  {description}"));
    }
    if policy.workflows.is_empty() {
        lines.push("Enrolled workflows: none".to_string());
        lines.push(format!(
            "  Enroll the pilot CI workflow with: curie {tier} factory-autonomy --agent {agent_id} \
             --enroll --repository-kind KIND --repository-host HOST --repository-id PROJECT_ID \
             --repository-path OWNER/NAME --workflow-id N"
        ));
    } else {
        lines.push("Enrolled workflows:".to_string());
        for workflow in &policy.workflows {
            lines.push(format!("  {}", workflow_label(workflow)));
            let source = if workflow.effective.source == "override" {
                "explicit override".to_string()
            } else {
                "inherited from the factory default".to_string()
            };
            lines.push(format!(
                "    Effective: {}, {source}",
                policy.level_label(workflow.effective.level)
            ));
            if let Some(description) = policy.level_description(workflow.effective.level) {
                lines.push(format!("    {description}"));
            }
            lines.push(format!(
                "    Changed by {} at {}; enrolled at {}",
                workflow.updated_by.login, workflow.updated_at, workflow.enrolled_at
            ));
        }
    }
    lines.push("Levels:".to_string());
    for info in &policy.levels {
        lines.push(format!(
            "  {} {}: {}",
            info.level, info.name, info.description
        ));
    }
    lines.push(policy.always_ask.clone());
    lines
}

/// The one-line headline of a write result.
pub fn factory_autonomy_write_headline(
    change: &FactoryAutonomyChange,
    policy: &AutonomyPolicy,
    changed: bool,
) -> String {
    match change {
        FactoryAutonomyChange::Inspect => format!("Policy version {}", policy.version),
        FactoryAutonomyChange::Default { level } => {
            let label = policy.level_label(*level);
            if changed {
                format!(
                    "Factory default is now {label} (policy version {})",
                    policy.version
                )
            } else {
                format!("No change: the factory default is already {label}")
            }
        }
        FactoryAutonomyChange::Override {
            repository,
            workflow_id,
            ..
        } => {
            let Some(workflow) = policy.workflow(repository, *workflow_id) else {
                return format!("Workflow {workflow_id} is not in the readback");
            };
            let phrase = effective_phrase(policy, workflow);
            if changed {
                format!(
                    "Workflow {} now {phrase} (policy version {})",
                    workflow_label(workflow),
                    policy.version
                )
            } else {
                format!(
                    "No change: workflow {} already {phrase}",
                    workflow_label(workflow)
                )
            }
        }
        FactoryAutonomyChange::Enroll {
            repository,
            path,
            workflow_id,
        } => {
            let start = policy
                .workflow(repository, *workflow_id)
                .map(|workflow| format!("; it {}", effective_phrase(policy, workflow)))
                .unwrap_or_default();
            if changed {
                format!("Enrolled {path} workflow {workflow_id}{start}")
            } else {
                format!("No change: {path} workflow {workflow_id} is already enrolled{start}")
            }
        }
    }
}

fn request_line(api_url: &str, request: &AutonomyRequest) -> String {
    format!(
        "{} {}{}  {}",
        request.method, api_url, request.path, request.body
    )
}

impl crate::ui::CliOutput for FactoryAutonomyOutput {
    fn to_json(&self) -> Value {
        let context = self.context();
        let policy = serde_json::to_value(&context.policy).unwrap_or(Value::Null);
        match self {
            Self::Read(_) => json!({
                "agent_id": context.agent_id,
                "action": "read",
                "changed": false,
                "policy": policy,
            }),
            Self::DryRun {
                change, request, ..
            } => json!({
                "dry_run": true,
                "plan": dry_run_plan(context, request.as_ref()),
                "agent_id": context.agent_id,
                "action": change.action(),
                "request": request,
                "policy": policy,
            }),
            Self::Written {
                change,
                request,
                changed,
                ..
            } => json!({
                "agent_id": context.agent_id,
                "action": change.action(),
                "changed": changed,
                "request": request,
                "policy": policy,
            }),
            Self::Conflict {
                change, request, ..
            } => json!({
                "agent_id": context.agent_id,
                "action": change.action(),
                "conflict": true,
                "code": "policy_version_conflict",
                "exit_code": crate::exit::ExitClass::Conflict.code(),
                "expected_version": request.expected_version(),
                "current_version": context.policy.version,
                "current_value": current_value(change, &context.policy),
                "retry": factory_autonomy_retry_command(
                    context.tier,
                    &context.agent_id,
                    &context.connection,
                    change,
                    context.policy.version,
                ),
                "request": request,
                "policy": policy,
            }),
        }
    }

    fn render(&self, ui: &crate::ui::Ui) {
        let context = self.context();
        let policy_lines =
            factory_autonomy_policy_lines(context.tier, &context.agent_id, &context.policy);
        match self {
            Self::Read(_) => {}
            Self::DryRun { request, .. } => {
                for line in dry_run_plan(context, request.as_ref()) {
                    ui.payload(&line);
                }
                ui.payload("Current policy:");
            }
            Self::Written {
                change, changed, ..
            } => ui.payload(&factory_autonomy_write_headline(
                change,
                &context.policy,
                *changed,
            )),
            Self::Conflict {
                change, request, ..
            } => {
                let sent = request
                    .expected_version()
                    .map(|version| version.to_string())
                    .unwrap_or_else(|| "none".to_string());
                ui.payload(&format!(
                    "Stale write refused: the policy is at version {}, not version {sent} as \
                     sent. Nothing was changed.",
                    context.policy.version
                ));
                ui.payload(&current_value_line(change, &context.policy));
                ui.payload(&format!(
                    "Retry against the current version with: {}",
                    factory_autonomy_retry_command(
                        context.tier,
                        &context.agent_id,
                        &context.connection,
                        change,
                        context.policy.version,
                    )
                ));
            }
        }
        for line in policy_lines {
            ui.payload_plain(&line);
        }
    }
}

fn dry_run_plan(context: &AutonomyContext, request: Option<&AutonomyRequest>) -> Vec<String> {
    match request {
        Some(request) => vec![format!(
            "would send {} (nothing is written under --dry-run)",
            request_line("", request)
        )],
        None => vec![format!(
            "read only: GET /agents/{}/factory-autonomy is the whole command",
            context.agent_id
        )],
    }
}

/// Emit the result through `Ui::emit`, then exit with
/// [`crate::exit::ExitClass::Conflict`] for a stale write, after dropping
/// `guards` (a port-forward) because `std::process::exit` does not unwind.
pub fn emit_factory_autonomy<G>(output: FactoryAutonomyOutput, guards: G) -> Result<()> {
    let ui = crate::ui::ui();
    ui.emit(&output);
    if let Some(class) = output.exit_class() {
        use std::io::Write as _;
        let _ = std::io::stdout().flush();
        crate::exit::exit_after_drop(class, guards);
    }
    drop(guards);
    Ok(())
}

// ---------------------------------------------------------------------------
// The handler.
// ---------------------------------------------------------------------------

/// Inputs of `<tier> factory-autonomy`.
#[derive(Debug, Clone)]
pub struct FactoryAutonomyOpts {
    pub api_url: String,
    pub api_key: String,
    /// The factory agent's id, or a name resolved through the agent list.
    pub agent: String,
    /// `cluster` or `local`, for the commands the output prints.
    pub tier: &'static str,
    /// The connection flags the caller set, shell-quoted (see
    /// [`AutonomyContext::connection`]).
    pub connection: Vec<String>,
    pub change: FactoryAutonomyChange,
    /// The version to compare against; `None` reads it first.
    pub expected_version: Option<i64>,
    pub dry_run: bool,
}

/// How an answer that is not a success reads to the operator.
fn refusal(
    opts: &FactoryAutonomyOpts,
    agent_id: &str,
    what: &str,
    status: reqwest::StatusCode,
    body: &str,
) -> anyhow::Error {
    let parsed: Option<Value> = serde_json::from_str(body).ok();
    let detail = parsed.as_ref().and_then(|value| value.get("detail"));
    let code = detail
        .and_then(|detail| detail.get("code"))
        .and_then(Value::as_str);
    let read = format!(
        "curie {} factory-autonomy --agent {}",
        opts.tier,
        crate::ops::shell_quote(agent_id)
    );
    let error = match (status.as_u16(), code) {
        (404, Some("factory_not_found")) => crate::exit::CliError::failure(format!(
            "{what} failed: no agent {agent_id} is visible to this credential"
        ))
        .with_fix(format!(
            "check the agent id; `curie {} agents` lists the agents this key can see",
            opts.tier
        )),
        (404, Some("workflow_not_enrolled")) => crate::exit::CliError::failure(format!(
            "{what} failed: that workflow is not enrolled in this factory's autonomy policy"
        ))
        .with_fix(format!(
            "enroll it first with `{read} --enroll --repository-kind KIND --repository-host \
             HOST --repository-id PROJECT_ID --repository-path OWNER/NAME --workflow-id N`, \
             or list the enrolled workflows with `{read}`"
        )),
        (422, Some("repository_not_bound")) => crate::exit::CliError::failure(format!(
            "{what} failed: no binding in this deployment's forges config lists that repository"
        ))
        .with_fix(
            "bind the repository in the forges config first (it is matched by kind, host and \
             project id), then enroll again",
        ),
        (409, Some("pilot_workflow_already_enrolled")) => crate::exit::CliError::failure(format!(
            "{what} failed: this factory already has its one pilot workflow enrolled"
        ))
        .with_fix(format!(
            "only one CI workflow is enrolled per factory; read it with `{read}`"
        )),
        (401 | 403, _) => crate::exit::CliError::failure(format!(
            "{what} failed with {status}: the platform API refused this credential"
        ))
        .with_fix("pass the release's platform API key with --api-key or CURIE_API_KEY"),
        (404, _) if detail.and_then(Value::as_str) == Some("Not Found") => {
            crate::exit::CliError::failure(format!(
                "{what} failed: this platform release does not have the factory autonomy \
                 endpoints, so it is older than this CLI"
            ))
            .with_fix("upgrade the release, or use a CLI matching it")
        }
        (422, _) => crate::exit::CliError::usage(format!(
            "{what} failed with {status}: the platform API refused the request: {}",
            body.trim()
        )),
        (502..=504, _) => crate::exit::CliError::transient(format!(
            "{what} failed with {status}: {}",
            body.trim()
        )),
        _ if status.is_redirection() => crate::exit::CliError::failure(format!(
            "{what} failed: the endpoint answered {status} with a redirect, which this CLI \
             never follows because it would carry the API key to another host"
        ))
        .with_fix("point --api-url at the platform API's own address"),
        _ => {
            crate::exit::CliError::failure(format!("{what} failed with {status}: {}", body.trim()))
        }
    };
    anyhow::Error::from(error)
}

/// The platform API, for the factory autonomy routes only.
struct AutonomyApi {
    base_url: String,
    api_key: String,
    http: reqwest::Client,
}

impl AutonomyApi {
    fn new(api_url: &str, api_key: &str) -> Result<Self> {
        let base_url = api_url.trim().trim_end_matches('/').to_string();
        if crate::api::is_insecure_endpoint(&base_url) {
            crate::ui::ui().warn(&format!(
                "API endpoint '{base_url}' uses cleartext HTTP; the API key will be sent \
                 unencrypted. Use an https:// URL for non-local endpoints."
            ));
        }
        // Never follow a redirect: it would carry `X-API-Key` to the host it
        // names. Loopback traffic never goes through a system proxy.
        let mut builder = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(30));
        if reqwest::Url::parse(&base_url)
            .ok()
            .and_then(|url| url.host_str().map(str::to_string))
            .is_some_and(|host| crate::oci_registry::is_loopback_host(&host))
        {
            builder = builder.no_proxy();
        }
        Ok(Self {
            base_url,
            api_key: api_key.to_string(),
            http: builder.build().context("building HTTP client")?,
        })
    }

    async fn send(
        &self,
        method: &str,
        path: &str,
        body: Option<&Value>,
    ) -> Result<(reqwest::StatusCode, String)> {
        let method = reqwest::Method::from_bytes(method.as_bytes())
            .with_context(|| format!("unsupported method {method}"))?;
        let mut request = self
            .http
            .request(method.clone(), format!("{}{path}", self.base_url))
            .header("X-API-Key", &self.api_key);
        if let Some(body) = body {
            request = request.json(body);
        }
        let response = request.send().await.map_err(|err| {
            let transient = err.is_connect() || err.is_timeout();
            let source = anyhow::Error::new(err).context(format!("{method} {path}"));
            let (message, remedy) = if transient {
                (
                    format!("the platform API at {} is unreachable", self.base_url),
                    format!(
                        "Run `curl -fsS {}/health` to check it, then retry.",
                        self.base_url
                    ),
                )
            } else {
                (
                    format!(
                        "the platform API at {} could not send the request",
                        self.base_url
                    ),
                    "Set --api-url to an absolute http(s) URL, then retry.".to_string(),
                )
            };
            crate::exit::operator_context(source, message, Some(remedy))
        })?;
        let status = response.status();
        let text = response
            .text()
            .await
            .with_context(|| format!("reading the answer to {method} {path}"))?;
        Ok((status, text))
    }
}

fn parse_policy(text: &str) -> Result<AutonomyPolicy> {
    let value: Value =
        serde_json::from_str(text).context("the factory autonomy readback is not JSON")?;
    AutonomyPolicy::from_value(&value)
}

async fn read_policy(
    api: &AutonomyApi,
    opts: &FactoryAutonomyOpts,
    agent_id: &str,
) -> Result<AutonomyPolicy> {
    let path = format!("/agents/{agent_id}/factory-autonomy");
    let (status, text) = api.send("GET", &path, None).await?;
    if !status.is_success() {
        return Err(refusal(
            opts,
            agent_id,
            "reading the autonomy policy",
            status,
            &text,
        ));
    }
    parse_policy(&text)
}

/// Read or change one factory's autonomy policy.
///
/// Returns the typed result; a stale write is the `Conflict` variant, not an
/// error, so its report is the verb's one JSON object.
pub async fn factory_autonomy(opts: FactoryAutonomyOpts) -> Result<FactoryAutonomyOutput> {
    let api_key = if opts.tier == "local" {
        crate::api::resolve_local_api_key(&opts.api_url, &opts.api_key)
    } else {
        opts.api_key.clone()
    };
    let agent_id = if uuid::Uuid::parse_str(opts.agent.trim()).is_ok() {
        opts.agent.trim().to_ascii_lowercase()
    } else {
        ApiClient::with_resolved_key(&opts.api_url, &api_key)?
            .find_agent(&opts.agent)
            .await?
            .id
    };
    let api = AutonomyApi::new(&opts.api_url, &api_key)?;
    let current = read_policy(&api, &opts, &agent_id).await?;
    let context = |policy: AutonomyPolicy| AutonomyContext {
        tier: opts.tier,
        agent_id: agent_id.clone(),
        policy,
        connection: opts.connection.clone(),
    };
    let expected = opts.expected_version.unwrap_or(current.version);
    let Some(request) = factory_autonomy_request(&agent_id, &opts.change, expected) else {
        if opts.dry_run {
            return Ok(FactoryAutonomyOutput::DryRun {
                context: context(current),
                change: opts.change.clone(),
                request: None,
            });
        }
        return Ok(FactoryAutonomyOutput::Read(context(current)));
    };
    if opts.dry_run {
        return Ok(FactoryAutonomyOutput::DryRun {
            context: context(current),
            change: opts.change.clone(),
            request: Some(request),
        });
    }
    let ui = crate::ui::ui();
    let checklist = ui.checklist();
    let step = checklist.step(&format!("{} {}", request.method, request.path));
    let (status, text) = match api
        .send(&request.method, &request.path, Some(&request.body))
        .await
    {
        Ok(answer) => answer,
        Err(err) => {
            step.fail("failed");
            return Err(err);
        }
    };
    if status == reqwest::StatusCode::CONFLICT {
        let parsed: Option<Value> = serde_json::from_str(&text).ok();
        let detail = parsed.as_ref().and_then(|value| value.get("detail"));
        if detail
            .and_then(|detail| detail.get("code"))
            .and_then(Value::as_str)
            == Some("policy_version_conflict")
        {
            step.fail("stale version");
            let current = detail
                .and_then(|detail| detail.get("current"))
                .context("the conflict answer carries no current policy")
                .and_then(AutonomyPolicy::from_value)?;
            return Ok(FactoryAutonomyOutput::Conflict {
                context: context(current),
                change: opts.change.clone(),
                request,
            });
        }
    }
    if !status.is_success() {
        step.fail("refused");
        return Err(refusal(
            &opts,
            &agent_id,
            &format!("{} {}", request.method, request.path),
            status,
            &text,
        ));
    }
    let saved = parse_policy(&text)?;
    let changed = match &opts.change {
        FactoryAutonomyChange::Enroll { .. } => status == reqwest::StatusCode::CREATED,
        _ => saved.version != expected,
    };
    step.done(if changed { "changed" } else { "unchanged" });
    Ok(FactoryAutonomyOutput::Written {
        context: context(saved),
        change: opts.change.clone(),
        request,
        changed,
    })
}

/// The connection flags for a retry command, shell-quoted: every `Some` value
/// is carried, in the order the verb resolves them. The caller passes the
/// resolved target, so a value equal to a built-in default still rides along.
/// The API key is never included.
pub fn factory_autonomy_connection_words(
    context: Option<&str>,
    api_url: Option<&str>,
    namespace: Option<&str>,
    release: Option<&str>,
) -> Vec<String> {
    let quote = crate::ops::shell_quote;
    let mut words = Vec::new();
    for (flag, value) in [
        ("--context", context),
        ("--api-url", api_url),
        ("--namespace", namespace),
        ("--release", release),
    ] {
        if let Some(value) = value {
            words.push(format!("{flag} {}", quote(value)));
        }
    }
    words
}

#[cfg(test)]
mod tests {
    use super::*;

    fn repository() -> AutonomyRepositoryIdentity {
        AutonomyRepositoryIdentity {
            kind: "github".to_string(),
            host: "github.com".to_string(),
            project_id: "1234".to_string(),
        }
    }

    fn policy_value(version: i64, default: u8, override_value: Value) -> Value {
        let (effective, source) = match &override_value {
            Value::Number(level) => (level.as_u64().unwrap(), "override"),
            _ => (u64::from(default), "default"),
        };
        json!({
            "version": version,
            "default": {"level": default, "updated_by": null, "updated_at": null},
            "workflows": [{
                "repository": {"kind": "github", "host": "github.com", "project_id": "1234", "path": "acme/app"},
                "workflow_id": 77,
                "override": override_value,
                "effective": {"level": effective, "source": source},
                "enrolled_at": "2026-12-01T00:00:00Z",
                "updated_by": {"id": "platform-key", "login": "platform key"},
                "updated_at": "2026-12-02T00:00:00Z",
            }],
            "levels": [
                {"level": 0, "name": "Off", "description": "Leave it alone."},
                {"level": 1, "name": "Supervised", "description": "Ask first."},
                {"level": 2, "name": "Guided", "description": "Decide details."},
                {"level": 3, "name": "Trusted", "description": "Decide structure."},
                {"level": 4, "name": "Autonomous", "description": "Decide contracts."},
            ],
            "always_ask": "Architectural and unknown scope always ask, even at Autonomous.",
        })
    }

    fn flags() -> FactoryAutonomyFlags {
        FactoryAutonomyFlags::default()
    }

    #[test]
    fn factory_autonomy_levels_parse_by_name_and_number() {
        for (raw, level) in [
            ("off", 0),
            ("Supervised", 1),
            ("GUIDED", 2),
            (" trusted ", 3),
            ("autonomous", 4),
            ("0", 0),
            ("4", 4),
        ] {
            assert_eq!(parse_autonomy_level(raw), Ok(level), "{raw:?}");
        }
        assert_eq!(
            parse_autonomy_override("inherit"),
            Ok(AutonomyOverride::Inherit)
        );
        assert_eq!(
            parse_autonomy_override("Trusted"),
            Ok(AutonomyOverride::Level(3))
        );
        assert_eq!(parse_autonomy_override("2"), Ok(AutonomyOverride::Level(2)));
    }

    #[test]
    fn factory_autonomy_levels_refuse_five_junk_and_a_default_inherit() {
        for raw in ["5", "-1", "256", "", "max", "trust", "2.0"] {
            assert!(
                parse_autonomy_level(raw).is_err(),
                "{raw:?} must be refused"
            );
            assert!(
                parse_autonomy_override(raw).is_err(),
                "{raw:?} must be refused"
            );
        }
        let err = parse_autonomy_level("inherit").expect_err("no inherit for the default");
        assert!(err.contains("no inherit"), "{err}");
    }

    #[test]
    fn factory_autonomy_resolve_maps_flags_to_one_change() {
        assert_eq!(
            FactoryAutonomyChange::resolve(flags()).unwrap(),
            (FactoryAutonomyChange::Inspect, None)
        );
        assert_eq!(
            FactoryAutonomyChange::resolve(FactoryAutonomyFlags {
                default_level: Some(3),
                expected_version: Some(4),
                ..flags()
            })
            .unwrap(),
            (FactoryAutonomyChange::Default { level: 3 }, Some(4))
        );
        let workflow = FactoryAutonomyFlags {
            workflow_id: Some(77),
            repository_kind: Some("github".to_string()),
            repository_host: Some("github.com".to_string()),
            repository_id: Some(" 1234 ".to_string()),
            ..flags()
        };
        assert_eq!(
            FactoryAutonomyChange::resolve(FactoryAutonomyFlags {
                override_level: Some(AutonomyOverride::Inherit),
                ..workflow.clone()
            })
            .unwrap(),
            (
                FactoryAutonomyChange::Override {
                    repository: repository(),
                    workflow_id: 77,
                    value: AutonomyOverride::Inherit
                },
                None
            )
        );
        assert_eq!(
            FactoryAutonomyChange::resolve(FactoryAutonomyFlags {
                enroll: true,
                repository_path: Some("acme/app".to_string()),
                ..workflow
            })
            .unwrap(),
            (
                FactoryAutonomyChange::Enroll {
                    repository: repository(),
                    path: "acme/app".to_string(),
                    workflow_id: 77
                },
                None
            )
        );
    }

    #[test]
    fn factory_autonomy_resolve_refuses_conflicting_or_partial_flags() {
        let refused = [
            FactoryAutonomyFlags {
                default_level: Some(2),
                enroll: true,
                ..flags()
            },
            FactoryAutonomyFlags {
                default_level: Some(2),
                workflow_id: Some(1),
                ..flags()
            },
            FactoryAutonomyFlags {
                workflow_id: Some(1),
                ..flags()
            },
            FactoryAutonomyFlags {
                expected_version: Some(1),
                ..flags()
            },
            FactoryAutonomyFlags {
                override_level: Some(AutonomyOverride::Level(3)),
                workflow_id: Some(1),
                repository_kind: Some("github".to_string()),
                repository_host: Some("   ".to_string()),
                repository_id: Some("1".to_string()),
                ..flags()
            },
            FactoryAutonomyFlags {
                default_level: Some(5),
                ..flags()
            },
        ];
        for flags in refused {
            let err = FactoryAutonomyChange::resolve(flags.clone())
                .expect_err(&format!("{flags:?} must be refused"));
            let (class, _) = crate::exit::classify(&err);
            assert_eq!(class, crate::exit::ExitClass::Usage, "{flags:?}: {err}");
        }
    }

    #[test]
    fn factory_autonomy_requests_match_the_api_bodies() {
        let agent = "11111111-1111-1111-1111-111111111111";
        assert!(factory_autonomy_request(agent, &FactoryAutonomyChange::Inspect, 3).is_none());
        let default =
            factory_autonomy_request(agent, &FactoryAutonomyChange::Default { level: 4 }, 3)
                .unwrap();
        assert_eq!(default.method, "PUT");
        assert_eq!(
            default.path,
            format!("/agents/{agent}/factory-autonomy/default")
        );
        assert_eq!(default.body, json!({"level": 4, "expected_version": 3}));
        let inherit = factory_autonomy_request(
            agent,
            &FactoryAutonomyChange::Override {
                repository: repository(),
                workflow_id: 77,
                value: AutonomyOverride::Inherit,
            },
            9,
        )
        .unwrap();
        assert_eq!(
            inherit.path,
            format!("/agents/{agent}/factory-autonomy/workflow")
        );
        assert_eq!(
            inherit.body,
            json!({
                "repository": {"kind": "github", "host": "github.com", "project_id": "1234"},
                "workflow_id": 77,
                "override": "inherit",
                "expected_version": 9,
            })
        );
        let enroll = factory_autonomy_request(
            agent,
            &FactoryAutonomyChange::Enroll {
                repository: repository(),
                path: "acme/app".to_string(),
                workflow_id: 77,
            },
            9,
        )
        .unwrap();
        assert_eq!(enroll.method, "POST");
        assert_eq!(
            enroll.path,
            format!("/agents/{agent}/factory-autonomy/workflows")
        );
        assert_eq!(
            enroll.body,
            json!({
                "repository": {"kind": "github", "host": "github.com", "project_id": "1234", "path": "acme/app"},
                "workflow_id": 77,
            })
        );
    }

    #[test]
    fn factory_autonomy_readback_round_trips_and_refuses_bad_levels() {
        let value = policy_value(6, 2, json!(4));
        let policy = AutonomyPolicy::from_value(&value).expect("parses");
        assert_eq!(serde_json::to_value(&policy).unwrap(), value);
        let inherit = policy_value(6, 2, json!("inherit"));
        assert_eq!(
            serde_json::to_value(AutonomyPolicy::from_value(&inherit).unwrap()).unwrap(),
            inherit
        );
        let mut bad = value.clone();
        bad["default"]["level"] = json!(5);
        assert!(AutonomyPolicy::from_value(&bad).is_err());
        let mut missing = value;
        missing.as_object_mut().unwrap().remove("always_ask");
        assert!(AutonomyPolicy::from_value(&missing).is_err());
    }

    #[test]
    fn factory_autonomy_human_view_names_levels_sources_and_actors() {
        let policy = AutonomyPolicy::from_value(&policy_value(6, 2, json!("inherit"))).unwrap();
        let lines = factory_autonomy_policy_lines("cluster", "agent-1", &policy).join("\n");
        for expected in [
            "Factory autonomy for agent agent-1 (policy version 6)",
            "Factory default: Guided (2), never set; this is the starting level",
            "  Decide details.",
            "acme/app #77 (github github.com, project 1234)",
            "Effective: Guided (2), inherited from the factory default",
            "Changed by platform key at 2026-12-02T00:00:00Z; enrolled at 2026-12-01T00:00:00Z",
            "  4 Autonomous: Decide contracts.",
            "Architectural and unknown scope always ask, even at Autonomous.",
        ] {
            assert!(
                lines.contains(expected),
                "missing {expected:?} in:\n{lines}"
            );
        }
        let explicit = AutonomyPolicy::from_value(&policy_value(7, 2, json!(4))).unwrap();
        let lines = factory_autonomy_policy_lines("cluster", "agent-1", &explicit).join("\n");
        assert!(
            lines.contains("Effective: Autonomous (4), explicit override"),
            "{lines}"
        );
    }

    #[test]
    fn retry_command_carries_every_connection_flag_it_is_given() {
        let change = FactoryAutonomyChange::Default { level: 3 };
        let bare = factory_autonomy_retry_command("local", "agent-1", &[], &change, 4);
        assert_eq!(
            bare,
            "curie local factory-autonomy --agent agent-1 --default trusted --expected-version 4"
        );
        assert!(factory_autonomy_connection_words(None, None, None, None).is_empty());
        let words = factory_autonomy_connection_words(
            Some("kind-a"),
            Some("http://h:1"),
            Some("ns 1"),
            Some("curie"),
        );
        assert_eq!(
            words,
            [
                "--context kind-a",
                "--api-url http://h:1",
                "--namespace 'ns 1'",
                "--release curie"
            ]
        );
        let kept = factory_autonomy_retry_command("cluster", "agent-1", &words, &change, 4);
        assert!(kept.contains(
            "--agent agent-1 --context kind-a --api-url http://h:1 --namespace 'ns 1' --release curie --default"
        ));
    }

    #[test]
    fn factory_autonomy_conflict_reports_current_value_and_retry() {
        let policy = AutonomyPolicy::from_value(&policy_value(8, 2, json!(4))).unwrap();
        let change = FactoryAutonomyChange::Override {
            repository: repository(),
            workflow_id: 77,
            value: AutonomyOverride::Inherit,
        };
        let request = factory_autonomy_request("agent-1", &change, 6).unwrap();
        let output = FactoryAutonomyOutput::Conflict {
            context: AutonomyContext {
                tier: "local",
                agent_id: "agent-1".to_string(),
                policy,
                connection: Vec::new(),
            },
            change,
            request,
        };
        assert_eq!(output.exit_class(), Some(crate::exit::ExitClass::Conflict));
        assert_eq!(crate::exit::ExitClass::Conflict.code(), 5);
        let value = crate::ui::CliOutput::to_json(&output);
        assert_eq!(value["expected_version"], 6);
        assert_eq!(value["current_version"], 8);
        assert_eq!(value["current_value"], 4);
        assert_eq!(
            value["retry"],
            "curie local factory-autonomy --agent agent-1 --repository-kind github \
             --repository-host github.com --repository-id 1234 --workflow-id 77 \
             --override inherit --expected-version 8"
        );
    }
}
