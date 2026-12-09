//! Opt-in, read-only HTTP views of PostgreSQL cluster and delivery state.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use axum::http::{HeaderValue, Method, StatusCode, header};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::any;
use axum::{Extension, Json};
use raddle_postgres::Store;
use raddle_postgres::cluster::{Cluster, NodeDiagnostic};
use raddle_postgres::operations::MessageCounts;
use schemars::JsonSchema;
use schemars::generate::Contract;
use serde::Serialize;
use serde_json::json;
use uuid::Uuid;

use crate::{ApiBuilder, ApiError, ErrorCode, Permission, Principal, specification};

/// Selects which real storage counts the administrative view may expose.
#[non_exhaustive]
pub enum AdminStorage {
    /// Report totals across one explicitly configured store.
    Total(Store),
    /// Report tenant-scoped counts from up to 32 configured bindings.
    /// No request data selects a tenant or a store.
    PerTenant(Vec<AdminTenantStorage>),
}

/// An application-approved row in the tenant storage view.
pub struct AdminTenantStorage {
    /// Display name of the bound database. Use a logical name, not a connection string.
    pub database: String,
    /// Actual tenant partition used to read the store.
    pub tenant: String,
    /// Store whose PostgreSQL rows are counted for this tenant.
    pub store: Store,
}

#[derive(Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
struct NodeView {
    node_id: Uuid,
    assigned_node_number: Option<i64>,
    label: String,
    started: String,
    last_health_check: String,
    active_agents: Vec<String>,
    leader: bool,
}

impl From<NodeDiagnostic> for NodeView {
    fn from(node: NodeDiagnostic) -> Self {
        let leader = node.is_leader();
        Self {
            node_id: node.id,
            assigned_node_number: node.number,
            label: node.label,
            started: node.started.to_rfc3339(),
            last_health_check: node.last_health_check.to_rfc3339(),
            active_agents: node.active_agents,
            leader,
        }
    }
}

impl ApiBuilder {
    /// Mounts the read-only node JSON and HTML views under `/_wolverine`.
    /// Both require a verified bearer principal, `Inspect`, and approval from
    /// the supplied policy. The policy approves visibility of the configured
    /// cluster and every storage row, which can span more than one tenant.
    pub fn admin_diagnostics(
        &mut self,
        cluster: Cluster,
        storage: AdminStorage,
        authorize: impl Fn(&Principal) -> Result<(), ApiError> + Send + Sync + 'static,
    ) -> Result<&mut Self, ApiError> {
        self.admin_diagnostics_at("/_wolverine", cluster, storage, authorize)
    }

    /// Mounts `GET /api/nodes` and `GET /views/nodes` at a custom literal
    /// prefix. Reads use the application-owned cluster and stores. Dropping
    /// the request drops the pending reads; no background work is started.
    pub fn admin_diagnostics_at(
        &mut self,
        prefix: &str,
        cluster: Cluster,
        storage: AdminStorage,
        authorize: impl Fn(&Principal) -> Result<(), ApiError> + Send + Sync + 'static,
    ) -> Result<&mut Self, ApiError> {
        if prefix.ends_with('/')
            || prefix
                .split('/')
                .any(|segment| matches!(segment, "." | ".."))
        {
            return Err(ApiError::invalid());
        }
        storage.validate()?;
        let nodes_path = format!("{prefix}/api/nodes");
        let html_path = format!("{prefix}/views/nodes");
        let registered = self.registered.clone();
        let index = self.registered.len() + 1;
        for path in [&nodes_path, &html_path] {
            if let Err(error) = self.reserve(path, "get") {
                self.registered = registered;
                return Err(error);
            }
        }
        let nodes_schema = specification::schema::<Vec<NodeView>>(
            "AdminNodes",
            Contract::Serialize,
            &mut self.schemas,
        );
        let mut json_operation = specification::operation("get", index, None, nodes_schema, 200);
        json_operation["tags"] = json!(["Admin diagnostics"]);
        let mut html = specification::operation("get", index + 1, None, json!({}), 200);
        html["tags"] = json!(["Admin diagnostics"]);
        html["responses"]["200"]["content"] = json!({"text/html":{"schema":{"type":"string"}}});
        self.paths
            .entry(nodes_path.clone())
            .or_insert_with(|| json!({}))["get"] = json_operation;
        self.paths
            .entry(html_path.clone())
            .or_insert_with(|| json!({}))["get"] = html;

        let authorize = Arc::new(authorize);
        let nodes_authorize = Arc::clone(&authorize);
        let nodes_cluster = cluster.clone();
        let storage = Arc::new(storage);
        // Axum's GET helper implicitly serves HEAD. These two routes are GET only.
        self.router = self
            .router
            .clone()
            .route(
                &nodes_path,
                any(
                    move |method: Method, Extension(principal): Extension<Principal>| {
                        let cluster = nodes_cluster.clone();
                        let authorize = Arc::clone(&nodes_authorize);
                        async move {
                            if let Some(rejection) = reject_method(&method) {
                                return Ok(rejection);
                            }
                            principal.require(Permission::Inspect)?;
                            authorize(&principal)?;
                            Ok::<_, ApiError>(uncached(
                                Json(nodes(&cluster).await?).into_response(),
                            ))
                        }
                    },
                ),
            )
            .route(
                &html_path,
                any(
                    move |method: Method, Extension(principal): Extension<Principal>| {
                        let cluster = cluster.clone();
                        let authorize = Arc::clone(&authorize);
                        let storage = Arc::clone(&storage);
                        async move {
                            if let Some(rejection) = reject_method(&method) {
                                return Ok(rejection);
                            }
                            principal.require(Permission::Inspect)?;
                            authorize(&principal)?;
                            let page = tokio::time::timeout(
                                Duration::from_secs(5),
                                render_view(&cluster, &storage),
                            )
                            .await
                            .map_err(|_| ApiError::unavailable())??;
                            let mut response = uncached(Html(page).into_response());
                            response.headers_mut().insert(
                                "content-security-policy",
                                HeaderValue::from_static(
                                    "default-src 'none'; frame-ancestors 'none'",
                                ),
                            );
                            Ok::<_, ApiError>(response)
                        }
                    },
                ),
            );
        Ok(self)
    }
}

impl AdminStorage {
    fn validate(&self) -> Result<(), ApiError> {
        if let Self::PerTenant(bindings) = self {
            let mut keys = HashSet::new();
            let valid = |value: &str| {
                !value.trim().is_empty()
                    && value.len() <= 128
                    && !value.chars().any(char::is_control)
            };
            if !(1..=32).contains(&bindings.len())
                || !bindings.iter().all(|binding| {
                    valid(&binding.database)
                        && valid(&binding.tenant)
                        && keys.insert((&binding.database, &binding.tenant))
                })
            {
                return Err(ApiError::invalid());
            }
        }
        Ok(())
    }
}

fn reject_method(method: &Method) -> Option<Response> {
    if *method == Method::GET {
        return None;
    }
    let mut response = ApiError::new(
        StatusCode::METHOD_NOT_ALLOWED,
        ErrorCode::MethodNotAllowed,
        "method not allowed",
    )
    .into_response();
    response
        .headers_mut()
        .insert(header::ALLOW, HeaderValue::from_static("GET"));
    Some(response)
}

fn uncached(mut response: Response) -> Response {
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response.headers_mut().insert(
        "x-content-type-options",
        HeaderValue::from_static("nosniff"),
    );
    response
}

async fn nodes(cluster: &Cluster) -> Result<Vec<NodeView>, ApiError> {
    cluster
        .diagnostic_nodes()
        .await
        .map(|rows| rows.into_iter().map(NodeView::from).collect())
        .map_err(|_| ApiError::unavailable())
}

async fn render_view(cluster: &Cluster, storage: &AdminStorage) -> Result<String, ApiError> {
    let mut page = String::from(
        "<!doctype html><html lang=\"en\"><head><meta charset=\"utf-8\"><title>Node diagnostics</title></head>\
         <body><h1>Active nodes</h1><table><thead><tr><th>Unique Id</th><th>Assigned Id</th><th>Label</th>\
         <th>Started</th><th>Last Health Check</th><th>Active Agents</th></tr></thead><tbody>",
    );
    for node in nodes(cluster).await? {
        let number = node
            .assigned_node_number
            .map_or_else(|| "Unassigned".into(), |n| n.to_string());
        let assigned = if node.leader {
            format!("{number} (leader)")
        } else {
            number
        };
        let agents = if node.active_agents.is_empty() {
            "None".into()
        } else {
            node.active_agents.join(", ")
        };
        page.push_str("<tr>");
        for value in [
            node.node_id.to_string(),
            assigned,
            node.label,
            node.started,
            node.last_health_check,
            agents,
        ] {
            cell(&mut page, &value);
        }
        page.push_str("</tr>");
    }
    page.push_str("</tbody></table><h2>Message Storage</h2><table><thead><tr>");
    if matches!(storage, AdminStorage::PerTenant(_)) {
        page.push_str("<th>Database Name</th><th>Tenant</th>");
    }
    page.push_str("<th>Incoming</th><th>Outgoing</th><th>Scheduled</th><th>Dead Letter</th><th>Handled</th></tr></thead><tbody>");
    match storage {
        AdminStorage::Total(store) => {
            page.push_str("<tr>");
            count_cells(&mut page, store.message_counts(None).await?);
            page.push_str("</tr>");
        }
        AdminStorage::PerTenant(bindings) => {
            for binding in bindings {
                let counts = binding.store.message_counts(Some(&binding.tenant)).await?;
                page.push_str("<tr>");
                cell(&mut page, &binding.database);
                cell(&mut page, &binding.tenant);
                count_cells(&mut page, counts);
                page.push_str("</tr>");
            }
        }
    }
    page.push_str("</tbody></table></body></html>");
    Ok(page)
}

fn count_cells(page: &mut String, counts: MessageCounts) {
    for count in [
        counts.incoming,
        counts.outgoing,
        counts.scheduled,
        counts.dead_letter,
        counts.handled,
    ] {
        cell(page, &count.to_string());
    }
}

fn cell(page: &mut String, value: &str) {
    page.push_str("<td>");
    for character in value.chars() {
        match character {
            '&' => page.push_str("&amp;"),
            '<' => page.push_str("&lt;"),
            '>' => page.push_str("&gt;"),
            character => page.push(character),
        }
    }
    page.push_str("</td>");
}
