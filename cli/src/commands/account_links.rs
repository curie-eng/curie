//! `curie cluster account-links`: see which Slack and GitHub accounts belong to
//! one person, or remove one link (ADR 0322).
//!
//! The list joins the operator reads `GET /identity/admin/{tenant}/links` and
//! `.../namespaces`, which already existed. `--unlink` calls the existing
//! `POST /identity/admin/{tenant}/links/{id}/revoke`. Nothing here creates a
//! link: only the person can, by proving both accounts.

use anyhow::{Context, Result};
use serde_json::{json, Value};
use std::collections::HashMap;

/// Rows per request; the API's own maximum.
const PAGE: usize = 200;

/// Output of `cluster account-links`: the dry-run plan, the active links, or
/// the removed link.
pub enum AccountLinksOutput {
    DryRun(crate::ui::DryRunPlan),
    List {
        tenant_id: String,
        links: Vec<Value>,
    },
    Removed {
        tenant_id: String,
        link_id: String,
        revoked_at: String,
    },
}

impl crate::ui::CliOutput for AccountLinksOutput {
    fn to_json(&self) -> Value {
        match self {
            Self::DryRun(plan) => plan.to_json(),
            Self::List { tenant_id, links } => json!({"tenant_id": tenant_id, "links": links}),
            Self::Removed {
                tenant_id,
                link_id,
                revoked_at,
            } => json!({
                "tenant_id": tenant_id,
                "removed": {"link_id": link_id, "revoked_at": revoked_at},
            }),
        }
    }

    fn render(&self, ui: &crate::ui::Ui) {
        match self {
            Self::DryRun(plan) => plan.render(ui),
            Self::List { links, .. } if links.is_empty() => {
                ui.payload("No accounts are linked.");
            }
            Self::List { links, .. } => {
                let text = |link: &Value, field: &str| {
                    link[field].as_str().unwrap_or_default().to_string()
                };
                let rows: Vec<Vec<String>> = links
                    .iter()
                    .map(|link| {
                        ["person_id", "provider", "account_id", "name", "link_id"]
                            .iter()
                            .map(|field| text(link, field))
                            .collect()
                    })
                    .collect();
                ui.payload_plain(&crate::ui::table(
                    &["PERSON", "PROVIDER", "ACCOUNT", "NAME", "LINK"],
                    &rows,
                    &[],
                ));
            }
            Self::Removed { link_id, .. } => {
                ui.payload(&format!(
                    "Link {link_id} is removed. The person can link the account again."
                ));
            }
        }
    }
}

/// Read every page of one identity resource.
async fn read_all(
    client: &crate::api::ApiClient,
    tenant: uuid::Uuid,
    resource: &str,
) -> Result<Vec<Value>> {
    let mut items = Vec::new();
    let mut after = String::new();
    loop {
        let mut page = client
            .directory_admin_read(&format!(
                "/identity/admin/{tenant}/{resource}?limit={PAGE}{after}"
            ))
            .await?;
        match page["items"].take() {
            Value::Array(rows) => items.extend(rows),
            _ => anyhow::bail!("the API answered no {resource} list"),
        }
        match page["next_cursor"].as_str() {
            Some(cursor) => after = format!("&after={cursor}"),
            None => return Ok(items),
        }
    }
}

/// The active links that belong to a person, one row each, grouped by person.
fn active_links(links: Vec<Value>, namespaces: &[Value]) -> Vec<Value> {
    let providers: HashMap<&str, &str> = namespaces
        .iter()
        .filter_map(|ns| Some((ns["id"].as_str()?, ns["provider"].as_str()?)))
        .collect();
    let mut rows: Vec<Value> = links
        .into_iter()
        .filter(|link| link["revoked_at"].is_null() && link["principal_id"].is_string())
        .map(|link| {
            let namespace = link["identity_namespace_id"].as_str().unwrap_or_default();
            json!({
                "person_id": link["principal_id"],
                "provider": providers.get(namespace),
                "account_id": link["provider_native_id"],
                "name": link["display_label"],
                "source": link["verification_source"],
                "link_id": link["id"],
            })
        })
        .collect();
    rows.sort_by_key(|row| {
        ["person_id", "provider", "account_id"].map(|f| row[f].as_str().unwrap_or("").to_string())
    });
    rows
}

/// List the active account links of a tenant, or remove one.
///
/// Args:
///   api_url, api_key: the platform API connection.
///   tenant: the tenant whose links to read.
///   unlink: the id of the link to remove, as the list shows it.
///   dry_run: print the requests and make none.
///
/// Returns:
///   The links, the removed link, or the dry-run plan.
pub async fn account_links(
    api_url: String,
    api_key: String,
    tenant: uuid::Uuid,
    unlink: Option<uuid::Uuid>,
    dry_run: bool,
) -> Result<AccountLinksOutput> {
    let base = format!("/identity/admin/{tenant}");
    if dry_run {
        let lines = match unlink {
            Some(link) => vec![format!("POST {api_url}{base}/links/{link}/revoke")],
            None => ["namespaces", "links"]
                .map(|resource| format!("GET {api_url}{base}/{resource}?limit={PAGE}"))
                .to_vec(),
        };
        return Ok(AccountLinksOutput::DryRun(crate::ui::DryRunPlan { lines }));
    }
    let client = crate::api::ApiClient::with_resolved_key(&api_url, &api_key)?;
    let tenant_id = tenant.to_string();
    if let Some(link) = unlink {
        let removed = client.revoke_identity_link(tenant, link).await?;
        return Ok(AccountLinksOutput::Removed {
            tenant_id,
            link_id: link.to_string(),
            revoked_at: removed["revoked_at"]
                .as_str()
                .context("the API answered no revocation time")?
                .to_string(),
        });
    }
    let namespaces = read_all(&client, tenant, "namespaces").await?;
    let links = active_links(read_all(&client, tenant, "links").await?, &namespaces);
    Ok(AccountLinksOutput::List { tenant_id, links })
}
