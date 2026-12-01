use std::collections::{BTreeMap, BTreeSet};

use anyhow::{bail, Context, Result};
use serde_json::{json, Value};

use super::{plain, run_capture, CommonOpts, OpsCommand};

const AGENT_LABEL: &str = "curietech.ai/agent";

struct AgentTemplate<'a> {
    object: &'a Value,
    name: &'a str,
    agent: &'a str,
    images: Vec<ImageField<'a>>,
}

struct ImageField<'a> {
    path: String,
    kind: &'static str,
    name: &'a str,
    image: &'a str,
}

fn image_fields(object: &Value) -> Result<Vec<ImageField<'_>>> {
    let mut fields = Vec::new();
    for kind in ["containers", "initContainers"] {
        let Some(containers) = object.pointer(&format!("/spec/podTemplate/spec/{kind}")) else {
            continue;
        };
        for (index, container) in containers
            .as_array()
            .context("SandboxTemplate container list is malformed")?
            .iter()
            .enumerate()
        {
            let name = container
                .get("name")
                .and_then(Value::as_str)
                .filter(|name| !name.is_empty())
                .context("SandboxTemplate container has no name")?;
            let image = container
                .get("image")
                .and_then(Value::as_str)
                .filter(|image| !image.is_empty())
                .context("SandboxTemplate container has no image")?;
            fields.push(ImageField {
                path: format!("/spec/podTemplate/spec/{kind}/{index}/image"),
                kind,
                name,
                image,
            });
        }
    }
    Ok(fields)
}

fn runner(object: &Value) -> Result<(usize, &str)> {
    let containers = object
        .pointer("/spec/podTemplate/spec/containers")
        .and_then(Value::as_array)
        .context("SandboxTemplate has no runner containers")?;
    let mut runners = containers
        .iter()
        .enumerate()
        .filter(|(_, container)| container.get("name").and_then(Value::as_str) == Some("runner"));
    let (index, container) = runners
        .next()
        .context("SandboxTemplate has no named runner")?;
    if runners.next().is_some() {
        bail!("SandboxTemplate has multiple named runners");
    }
    let image = container
        .get("image")
        .and_then(Value::as_str)
        .filter(|image| !image.is_empty())
        .context("SandboxTemplate has no runner image")?;
    Ok((index, image))
}

fn platform_templates<'a>(
    list: &'a Value,
    values: &Value,
    release: &str,
) -> Result<(&'a str, &'a Value, Vec<AgentTemplate<'a>>)> {
    let fullname = super::release_fullname_from_values(release, values);
    let items = list
        .get("items")
        .and_then(Value::as_array)
        .context("SandboxTemplate list has no items")?;
    let owns = |object: &Value| {
        object
            .pointer("/metadata/labels/app.kubernetes.io~1instance")
            .and_then(Value::as_str)
            == Some(release)
    };
    let generic_name = format!("{fullname}-runner");
    let generic = items
        .iter()
        .find(|item| {
            owns(item)
                && item.pointer("/metadata/name").and_then(Value::as_str) == Some(&generic_name)
        })
        .context("the release's platform SandboxTemplate is missing")?;
    if generic
        .pointer("/metadata/annotations/meta.helm.sh~1release-name")
        .and_then(Value::as_str)
        != Some(release)
    {
        bail!("the platform SandboxTemplate has ambiguous release ownership");
    }
    let (_, target) = runner(generic)?;
    let platform_fields = image_fields(generic)?;
    let runner_slots: Vec<_> = platform_fields
        .iter()
        .filter(|field| field.image == target)
        .collect();
    let prefix = format!("{fullname}-agent-");
    let layers = values
        .pointer("/agentSandbox/runnerImages")
        .and_then(Value::as_object);
    let mut agents = Vec::new();
    for object in items.iter().filter(|item| owns(item)) {
        let name = object
            .pointer("/metadata/name")
            .and_then(Value::as_str)
            .context("release SandboxTemplate has no name")?;
        let Some(agent) = name
            .strip_prefix(&prefix)
            .and_then(|name| name.strip_suffix("-runner"))
        else {
            continue;
        };
        let owner = object
            .pointer("/metadata/annotations/meta.helm.sh~1release-name")
            .and_then(Value::as_str);
        if owner.is_some() {
            continue;
        }
        if layers
            .and_then(|layers| layers.get(agent))
            .is_some_and(|layer| !layer.is_null())
        {
            continue;
        }
        if agent.is_empty()
            || object
                .pointer("/spec/podTemplate/metadata/labels/curietech.ai~1agent")
                .and_then(Value::as_str)
                != Some(agent)
        {
            bail!("SandboxTemplate {name} has ambiguous agent ownership; refusing to adopt it");
        }
        let managed_by = object
            .pointer("/metadata/labels/app.kubernetes.io~1managed-by")
            .and_then(Value::as_str);
        if !matches!(managed_by, Some("curie-cli" | "Helm")) {
            bail!("SandboxTemplate {name} has ambiguous manager ownership; refusing to adopt it");
        }
        let (_, image) = runner(object).with_context(|| format!("SandboxTemplate {name}"))?;
        let images = image_fields(object)?
            .into_iter()
            .filter(|field| {
                field.image == image
                    || runner_slots
                        .iter()
                        .any(|slot| slot.kind == field.kind && slot.name == field.name)
            })
            .collect();
        agents.push(AgentTemplate {
            object,
            name,
            agent,
            images,
        });
    }
    Ok((target, generic, agents))
}

/// `kubectl` argv that records a deployed agent's Secret references where
/// runner admission reads them: an annotation on the release Namespace.
///
/// The worker cannot write Namespaces, so only the operator's identity can
/// approve an agent label or a Secret key for a CLI-created template. A merge
/// patch sets this agent's key and leaves every other annotation alone.
pub(crate) fn admission_registration_args(
    namespace: &str,
    fullname: &str,
    agent: &str,
    refs: &BTreeSet<String>,
) -> Vec<String> {
    let key = format!("{fullname}.runner-admission.curietech.ai/{agent}");
    let value = refs
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .join("\n");
    let patch = json!({"metadata": {"annotations": {key: value}}});
    [
        "kubectl",
        "patch",
        "namespace",
        namespace,
        "--type=merge",
        "-p",
        &patch.to_string(),
    ]
    .into_iter()
    .map(str::to_string)
    .collect()
}

/// What to tell an operator whose identity cannot record the registration.
pub(crate) fn admission_registration_hint(namespace: &str) -> String {
    format!(
        "runner admission reads deployed agents from annotations on namespace {namespace}, \
         so this identity needs patch on that Namespace"
    )
}

async fn read_env_source(
    common: &CommonOpts,
    kind: &str,
    name: &str,
    optional: bool,
) -> Result<Vec<String>> {
    let command = OpsCommand::new(
        "kubectl",
        vec![
            plain("-n"),
            plain(&common.namespace),
            plain("get"),
            plain(kind),
            plain(name),
            plain(if optional {
                "--ignore-not-found"
            } else {
                "--ignore-not-found=false"
            }),
            plain("-o"),
            plain("go-template={{range $key, $value := .data}}{{printf \"%s\\n\" $key}}{{end}}"),
        ],
    );
    let (ok, stdout, _) = run_capture(&command).await?;
    if !ok {
        bail!("could not read keys from {kind} {name} for the runner template");
    }
    Ok(stdout.lines().map(str::to_string).collect())
}

fn valid_env_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    bytes
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || b"_.-".contains(&first))
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || b"_.-".contains(&byte))
}

async fn explicit_env(common: &CommonOpts, container: &Value) -> Result<Option<Vec<Value>>> {
    let Some(sources) = container.get("envFrom").and_then(Value::as_array) else {
        return Ok(None);
    };
    if !sources
        .iter()
        .any(|source| source.get("secretRef").is_some())
    {
        return Ok(None);
    }
    let mut imports = BTreeMap::new();
    for source in sources {
        let (kind, field, reference) = if let Some(reference) = source.get("secretRef") {
            ("secret", "secretKeyRef", reference)
        } else {
            (
                "configmap",
                "configMapKeyRef",
                source
                    .get("configMapRef")
                    .context("invalid runner envFrom source")?,
            )
        };
        let name = reference
            .get("name")
            .and_then(Value::as_str)
            .filter(|name| !name.is_empty())
            .context("runner envFrom source has no name")?;
        let optional = reference
            .get("optional")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let prefix = source
            .get("prefix")
            .and_then(Value::as_str)
            .unwrap_or_default();
        for key in read_env_source(common, kind, name, optional).await? {
            let env_name = format!("{prefix}{key}");
            if valid_env_name(&env_name) {
                imports.insert(
                    env_name.clone(),
                    json!({
                        "name": env_name,
                        "valueFrom": {(field): {"name": name, "key": key, "optional": optional}}
                    }),
                );
            }
        }
    }
    let existing = container.get("env").and_then(Value::as_array);
    for entry in existing.into_iter().flatten() {
        if let Some(name) = entry.get("name").and_then(Value::as_str) {
            imports.remove(name);
        }
    }
    Ok(Some(
        imports
            .into_values()
            .chain(existing.into_iter().flatten().cloned())
            .collect(),
    ))
}

/// Every Secret key the containers of `template` read by explicit reference.
pub(crate) fn template_secret_references(template: &Value) -> BTreeSet<String> {
    ["containers", "initContainers"]
        .into_iter()
        .filter_map(|kind| template.pointer(&format!("/spec/podTemplate/spec/{kind}")))
        .filter_map(Value::as_array)
        .flatten()
        .filter_map(|container| container.get("env").and_then(Value::as_array))
        .flat_map(|env| secret_references(env))
        .collect()
}

fn secret_references(env: &[Value]) -> impl Iterator<Item = String> + '_ {
    env.iter().filter_map(|entry| {
        let reference = entry.pointer("/valueFrom/secretKeyRef")?;
        let name = reference.get("name")?.as_str()?;
        let key = reference.get("key")?.as_str()?;
        Some(format!("{name}/{key}"))
    })
}

async fn read_json(command: &OpsCommand) -> Result<Value> {
    let (ok, stdout, stderr) = run_capture(command).await?;
    if !ok {
        bail!(
            "SandboxTemplate reconciliation read failed: {}",
            crate::schema_window::redact_probe_text(stderr.trim())
        );
    }
    serde_json::from_str(&stdout)
        .context("SandboxTemplate reconciliation read returned malformed JSON")
}

/// When a pass over the deployed templates runs relative to `helm upgrade`.
#[derive(Clone, Copy, PartialEq)]
enum Pass {
    /// Before Helm installs the target policy. Only what no chart decides:
    /// explicit Secret references and the agent's registration.
    BeforeHelm,
    /// After Helm. Also what the target chart decides: the runner pod labels
    /// and the platform runner image.
    AfterHelm,
}

/// Read one Helm document about the release. Ahead of Helm, `None` is Helm
/// positively reporting that the release does not exist: it serves no worker
/// and owns no template yet, so there is nothing to prepare.
async fn read_release(command: &OpsCommand, pass: Pass) -> Result<Option<Value>> {
    let (ok, stdout, stderr) = run_capture(command).await?;
    if !ok {
        if pass == Pass::BeforeHelm && super::failure_reason(&stderr) == "Error: release: not found"
        {
            return Ok(None);
        }
        bail!(
            "SandboxTemplate reconciliation read failed: {}",
            crate::schema_window::redact_probe_text(stderr.trim())
        );
    }
    serde_json::from_str(&stdout)
        .map(Some)
        .context("SandboxTemplate reconciliation read returned malformed JSON")
}

async fn observe(common: &CommonOpts, pass: Pass) -> Result<Option<(Value, Value)>> {
    let Some(history) = read_release(&super::helm_history_cmd(common), pass).await? else {
        return Ok(None);
    };
    // Nor does a release whose every revision failed before it deployed.
    if pass == Pass::BeforeHelm
        && history.as_array().is_some_and(|rows| {
            !rows
                .iter()
                .any(|row| row.get("status").and_then(Value::as_str) == Some("deployed"))
        })
    {
        return Ok(None);
    }
    let revision = crate::cluster_secrets::serving_revision(&history, &common.release)
        .map_err(anyhow::Error::msg)?;
    let Some(values) = read_release(
        &crate::cluster_secrets::helm_get_json(common, "values", true, revision),
        pass,
    )
    .await?
    else {
        return Ok(None);
    };
    if values
        .pointer("/agentSandbox/deploy")
        .and_then(Value::as_bool)
        == Some(false)
    {
        return Ok(None);
    }
    let list = read_json(&OpsCommand::new(
        "kubectl",
        vec![
            plain("-n"),
            plain(&common.namespace),
            plain("get"),
            plain(crate::connectors::SANDBOX_TEMPLATE_KIND),
            plain("-l"),
            plain(format!("app.kubernetes.io/instance={}", common.release)),
            plain("-o"),
            plain("json"),
        ],
    ))
    .await?;
    Ok(Some((values, list)))
}

pub(super) async fn verify(common: &CommonOpts) -> Result<()> {
    let Some((values, list)) = observe(common, Pass::AfterHelm).await? else {
        return Ok(());
    };
    let (target, _, templates) = platform_templates(&list, &values, &common.release)?;
    for template in templates {
        for field in template.images {
            if field.image != target {
                bail!(
                    "SandboxTemplate {} {} {} still renders {}, expected the platform runner {}",
                    template.name,
                    field.kind,
                    field.name,
                    field.image,
                    target
                );
            }
        }
    }
    Ok(())
}

/// Make every deployed template admissible under the target policy before
/// Helm installs it: replace whole-Secret imports with explicit references
/// and register each agent. Helm resumes the worker as its last step, so a
/// template left for [`reconcile`] could have a claim refused in between.
/// Every released policy admits the result, so this is safe ahead of Helm.
pub(super) async fn prepare(common: &CommonOpts) -> Result<()> {
    migrate(common, Pass::BeforeHelm).await
}

/// Align every deployed template with the chart Helm just applied: its
/// runner pod labels and platform runner image, plus anything [`prepare`]
/// covers, for a caller that had no chance to run it.
pub(super) async fn reconcile(common: &CommonOpts) -> Result<()> {
    migrate(common, Pass::AfterHelm).await
}

async fn migrate(common: &CommonOpts, pass: Pass) -> Result<()> {
    let Some((values, list)) = observe(common, pass).await? else {
        return Ok(());
    };
    let (target, generic, templates) = platform_templates(&list, &values, &common.release)?;
    let fullname = super::release_fullname_from_values(&common.release, &values);
    for template in templates {
        let replacements: Vec<_> = template
            .images
            .iter()
            .filter(|field| pass == Pass::AfterHelm && field.image != target)
            .collect();
        let version = template
            .object
            .pointer("/metadata/resourceVersion")
            .and_then(Value::as_str)
            .context("deployment-created SandboxTemplate has no resourceVersion")?;
        let mut patch =
            vec![json!({"op": "test", "path": "/metadata/resourceVersion", "value": version})];
        if pass == Pass::AfterHelm {
            let label_path = "/spec/podTemplate/metadata/labels";
            let mut expected = generic
                .pointer(label_path)
                .and_then(Value::as_object)
                .context("the chart runner SandboxTemplate has no pod labels")?
                .clone();
            expected.insert(AGENT_LABEL.into(), json!(template.agent));
            if template
                .object
                .pointer(label_path)
                .and_then(Value::as_object)
                != Some(&expected)
            {
                patch.push(json!({"op": "add", "path": label_path, "value": expected}));
            }
        }
        patch.extend(replacements.into_iter().map(|field| {
            json!({
                "op": "replace", "path": field.path, "value": target
            })
        }));
        let mut refs = BTreeSet::new();
        for kind in ["containers", "initContainers"] {
            let path = format!("/spec/podTemplate/spec/{kind}");
            let Some(containers) = template.object.pointer(&path).and_then(Value::as_array) else {
                continue;
            };
            for (index, container) in containers.iter().enumerate() {
                if let Some(env) = explicit_env(common, container).await? {
                    refs.extend(secret_references(&env));
                    patch.push(
                        json!({"op": "add", "path": format!("{path}/{index}/env"), "value": env}),
                    );
                    patch.push(json!({"op": "remove", "path": format!("{path}/{index}/envFrom")}));
                } else if let Some(env) = container.get("env").and_then(Value::as_array) {
                    refs.extend(secret_references(env));
                }
            }
        }
        let args = admission_registration_args(&common.namespace, &fullname, template.agent, &refs);
        let command = OpsCommand::new("kubectl", args.iter().skip(1).map(plain).collect());
        let (ok, _, stderr) = run_capture(&command).await?;
        if !ok {
            bail!(
                "could not register deployed runner {} for admission ({}): {}",
                template.name,
                admission_registration_hint(&common.namespace),
                crate::schema_window::redact_probe_text(stderr.trim())
            );
        }
        if patch.len() == 1 {
            continue;
        }
        let patch = Value::Array(patch);
        let command = OpsCommand::new(
            "kubectl",
            vec![
                plain("-n"),
                plain(&common.namespace),
                plain("patch"),
                plain(crate::connectors::SANDBOX_TEMPLATE_KIND),
                plain(template.name),
                plain("--type=json"),
                plain("-p"),
                plain(patch.to_string()),
            ],
        );
        let (ok, _, stderr) = run_capture(&command).await?;
        if !ok {
            bail!(
                "could not reconcile SandboxTemplate {}: {}",
                template.name,
                crate::schema_window::redact_probe_text(stderr.trim())
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    // Metadata and named-container shapes follow the Kubernetes object APIs:
    // https://kubernetes.io/docs/reference/kubernetes-api/common-definitions/object-meta/
    // https://kubernetes.io/docs/reference/kubernetes-api/workload-resources/pod-v1/#Container
    fn object(
        name: &str,
        agent: Option<&str>,
        manager: &str,
        owner: Option<&str>,
        image: &str,
    ) -> Value {
        let mut value = json!({
            "metadata": {"name": name, "resourceVersion": "3", "labels": {
                "app.kubernetes.io/instance": "acme", "app.kubernetes.io/managed-by": manager}},
            "spec": {"podTemplate": {"metadata": {"labels": {}}, "spec": {
                "containers": [{"name": "sidecar", "image": "acme-sidecar:stable"},
                               {"name": "runner", "image": image}]}}}
        });
        if let Some(agent) = agent {
            value["spec"]["podTemplate"]["metadata"]["labels"]["curietech.ai/agent"] = json!(agent);
        }
        if let Some(owner) = owner {
            value["metadata"]["annotations"] = json!({"meta.helm.sh/release-name": owner});
        }
        value
    }

    #[test]
    fn platform_agent_template_canary_selects_cli_and_legacy_clones_only() {
        let items = json!({"items": [
            object("acme-curie-runner", None, "Helm", Some("acme"), "acme-runner:new"),
            object("acme-curie-agent-acme-bot-runner", Some("acme-bot"), "curie-cli", None, "acme-runner:old"),
            object("acme-curie-agent-acme-legacy-runner", Some("acme-legacy"), "Helm", None, "acme-runner:old"),
            object("acme-curie-agent-acme-chart-runner", Some("acme-chart"), "Helm", Some("acme"), "acme-runner:new"),
            object("acme-curie-agent-acme-foreign-runner", Some("acme-foreign"), "Helm", Some("other"), "acme-runner:old"),
            object("acme-curie-agent-acme-layer-runner", Some("acme-layer"), "curie-cli", None, "acme-layer:old")
        ]});
        let (target, _, selected) = platform_templates(
            &items,
            &json!({"agentSandbox": {"runnerImages": {
            "acme-layer": "acme-layer:old"}}}),
            "acme",
        )
        .unwrap();
        assert_eq!(target, "acme-runner:new");
        assert_eq!(
            selected
                .iter()
                .map(|template| template.name)
                .collect::<Vec<_>>(),
            vec![
                "acme-curie-agent-acme-bot-runner",
                "acme-curie-agent-acme-legacy-runner"
            ]
        );
        assert!(selected.iter().all(|template| template.images.len() == 1
            && template.images[0].path == "/spec/podTemplate/spec/containers/1/image"));
    }

    #[test]
    fn registration_annotates_only_the_agent_key_on_the_release_namespace() {
        let refs = BTreeSet::from([
            "acme-runner-env/ACME_TOKEN".to_string(),
            "acme-init-env/ACME_INIT".to_string(),
        ]);
        let args = admission_registration_args("acme-ns", "acme-curie", "acme-bot", &refs);
        assert_eq!(
            args[..6],
            [
                "kubectl",
                "patch",
                "namespace",
                "acme-ns",
                "--type=merge",
                "-p"
            ]
        );
        assert_eq!(
            serde_json::from_str::<Value>(&args[6]).unwrap(),
            json!({"metadata": {"annotations": {
                "acme-curie.runner-admission.curietech.ai/acme-bot":
                    "acme-init-env/ACME_INIT\nacme-runner-env/ACME_TOKEN"
            }}})
        );
        let empty =
            admission_registration_args("acme-ns", "acme-curie", "acme-bot", &BTreeSet::new());
        assert_eq!(
            serde_json::from_str::<Value>(&empty[6]).unwrap()["metadata"]["annotations"]
                ["acme-curie.runner-admission.curietech.ai/acme-bot"],
            ""
        );
    }

    #[test]
    fn platform_agent_template_canary_rejects_a_foreign_generic_template() {
        let list = json!({"items": [object("acme-curie-runner", None, "Helm", Some("other"), "acme-runner:new")]});
        assert!(platform_templates(&list, &json!({}), "acme").is_err());
    }

    #[test]
    fn platform_agent_template_canary_rejects_ambiguous_ownership_and_missing_runner() {
        let generic = object(
            "acme-curie-runner",
            None,
            "Helm",
            Some("acme"),
            "acme-runner:new",
        );
        for invalid in [
            object(
                "acme-curie-agent-acme-bot-runner",
                None,
                "curie-cli",
                None,
                "acme-runner:old",
            ),
            object(
                "acme-curie-agent-acme-bot-runner",
                Some("another-agent"),
                "curie-cli",
                None,
                "acme-runner:old",
            ),
            object(
                "acme-curie-agent-acme-bot-runner",
                Some("acme-bot"),
                "another-manager",
                None,
                "acme-runner:old",
            ),
            object(
                "acme-curie-agent-acme-bot-runner",
                Some("acme-bot"),
                "curie-cli",
                None,
                "",
            ),
        ] {
            let list = json!({"items": [generic, invalid]});
            assert!(platform_templates(&list, &json!({}), "acme").is_err());
        }
    }
}
