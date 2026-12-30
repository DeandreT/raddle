//! Real HTTP and PostgreSQL fixtures for the opt-in admin diagnostics.
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use axum::extract::Request;
use axum::http::HeaderMap;
use axum::middleware::{self, Next};
use axum::response::Response;
use chrono::{DateTime, Utc};
use raddle::RuntimeBuilder;
use raddle::wire::{Envelope, WireMessage};
use raddle_axum::admin_diagnostics::{AdminStorage, AdminTenantStorage};
use raddle_axum::{Api, ApiBuilder, ApiError, Permission, Principal};
use raddle_postgres::cluster::{AgentSpec, Cluster, ClusterOptions, NodeIdentity};
use raddle_postgres::{
    DeadLetterAction, DeadLetterSelection, Delivery, DeliveryKind, FailureDisposition, RetryPolicy,
    Store,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::PgPool;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
struct Work(String);

impl WireMessage for Work {
    const NAME: &'static str = "admin.fixture";
    const VERSION: u32 = 1;
}

fn authenticate(headers: &HeaderMap) -> Result<Principal, ApiError> {
    let (subject, permission) = match headers.get("authorization").and_then(|h| h.to_str().ok()) {
        Some("Bearer operator") => ("operator", Permission::Inspect),
        Some("Bearer inspector") => ("inspector", Permission::Inspect),
        Some("Bearer member") => ("operator", Permission::Invoke),
        _ => return Err(ApiError::unauthorized()),
    };
    Principal::try_new("verified-operator-tenant", subject, [permission])
}

fn authorize(principal: &Principal) -> Result<(), ApiError> {
    if principal.subject() != "operator" {
        return Err(ApiError::forbidden());
    }
    Ok(())
}

async fn cluster(pool: &PgPool, namespace: &str) -> Cluster {
    let options = ClusterOptions::new(
        namespace,
        &["worker"],
        vec![
            AgentSpec::leader("worker").unwrap(),
            AgentSpec::new("delivery", "worker").unwrap(),
        ],
    )
    .unwrap()
    .with_timing(
        Duration::from_secs(120),
        Duration::from_secs(90),
        Duration::from_secs(5),
    )
    .unwrap();
    Cluster::connect(pool.clone(), options).await.unwrap()
}

async fn serve(router: axum::Router) -> (String, tokio::sync::oneshot::Sender<()>, JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
    });
    (url, stop, server)
}

fn app() -> ApiBuilder {
    ApiBuilder::new(RuntimeBuilder::default().build(), authenticate)
}

async fn stage(store: &Store, tenant: &str, deliveries: &[Delivery], now: DateTime<Utc>) {
    let envelope = Envelope::encode(&Work("fixture-payload-is-private".into())).unwrap();
    let mut scope = store.begin().await.unwrap();
    scope
        .stage("admin-fixture", tenant, &envelope, deliveries)
        .await
        .unwrap();
    scope.commit(now).await.unwrap();
}

#[sqlx::test(migrations = false)]
#[ignore = "requires a disposable PostgreSQL cluster via DATABASE_URL"]
async fn default_and_custom_admin_views_use_live_nodes_and_store_counts(pool: PgPool) {
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    let cluster = cluster(&pool, "admin-fixture").await;
    let first_id = Uuid::new_v4();
    let second_id = Uuid::new_v4();
    let identity = |id| NodeIdentity::new(id, "tcp://127.0.0.1:9000/control", "1").unwrap();
    let before: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&pool)
        .await
        .unwrap();
    let first = cluster
        .register_identified(&identity(first_id), "<first&>", &["worker"])
        .await
        .unwrap();
    let second = cluster
        .register_identified(&identity(second_id), "second", &["worker"])
        .await
        .unwrap();
    let legacy = cluster.register("legacy", &["worker"]).await.unwrap();
    let unrelated = ClusterOptions::new(
        "foreign-namespace",
        &["worker"],
        vec![AgentSpec::leader("worker").unwrap()],
    )
    .unwrap();
    let other = Cluster::connect(pool.clone(), unrelated).await.unwrap();
    other
        .register("other-namespace", &["worker"])
        .await
        .unwrap();
    cluster.heartbeat(&first).await.unwrap();
    let first_number = cluster.node_record(first_id).await.unwrap().unwrap().number;
    let second_number = cluster
        .node_record(second_id)
        .await
        .unwrap()
        .unwrap()
        .number;
    let leader = cluster.acquire_leadership(&first).await.unwrap().unwrap();
    let delivery = cluster.acquire(&first, "delivery").await.unwrap().unwrap();

    let now = Utc::now();
    let future = now + chrono::Duration::hours(2);
    stage(
        &store,
        "alpha",
        &[
            Delivery::new(DeliveryKind::Local, "incoming", now),
            Delivery::new(DeliveryKind::Remote, "outgoing", now),
            Delivery::new(DeliveryKind::Local, "scheduled", future),
            Delivery::new(DeliveryKind::Remote, "scheduled-outgoing", future),
            Delivery::new(DeliveryKind::Local, "handled", now),
            Delivery::new(DeliveryKind::Local, "dead", now),
            Delivery::new(DeliveryKind::Local, "archived", now),
        ],
        now,
    )
    .await;
    let claim = store
        .claim_for(
            DeliveryKind::Local,
            "handled",
            1,
            Duration::from_secs(60),
            now,
        )
        .await
        .unwrap()
        .remove(0);
    store
        .execution(&claim, now)
        .await
        .unwrap()
        .commit(now)
        .await
        .unwrap();
    for destination in ["dead", "archived"] {
        let claim = store
            .claim_for(
                DeliveryKind::Local,
                destination,
                1,
                Duration::from_secs(60),
                now,
            )
            .await
            .unwrap()
            .remove(0);
        store
            .fail(
                &claim,
                FailureDisposition::Reject,
                RetryPolicy::default(),
                "fixture",
                now,
            )
            .await
            .unwrap();
    }
    let archived = store
        .summarize_dead_letters(
            "alpha",
            &DeadLetterSelection {
                destination: Some("archived"),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        archived
            .apply(
                "alpha",
                DeadLetterAction::Archive,
                "operator",
                "fixture",
                now
            )
            .await
            .unwrap()
            .changed,
        1
    );
    stage(
        &store,
        "beta",
        &[
            Delivery::new(DeliveryKind::Local, "beta-incoming", now),
            Delivery::new(DeliveryKind::Local, "beta-future", future),
        ],
        now,
    )
    .await;
    stage(
        &store,
        "unlisted",
        &[Delivery::new(
            DeliveryKind::Remote,
            "unlisted-outgoing",
            now,
        )],
        now,
    )
    .await;

    let mut builder = app();
    builder
        .admin_diagnostics(
            cluster.clone(),
            AdminStorage::Total(store.clone()),
            authorize,
        )
        .unwrap();
    let per_tenant = AdminStorage::PerTenant(vec![
        AdminTenantStorage {
            database: "alpha <db>".into(),
            tenant: "alpha".into(),
            store: store.clone(),
        },
        AdminTenantStorage {
            database: "beta db".into(),
            tenant: "beta".into(),
            store: store.clone(),
        },
    ]);
    builder
        .admin_diagnostics_at(
            "/internal/diagnostics",
            cluster.clone(),
            per_tenant,
            authorize,
        )
        .unwrap();
    assert!(
        builder
            .admin_diagnostics_at(
                "/bad/{literal}",
                cluster.clone(),
                AdminStorage::Total(store.clone()),
                authorize
            )
            .is_err()
    );
    assert!(
        builder
            .admin_diagnostics(
                cluster.clone(),
                AdminStorage::Total(store.clone()),
                authorize
            )
            .is_err()
    );
    let api: Api = builder.build();
    let spec = api.specification();
    for prefix in ["/_wolverine", "/internal/diagnostics"] {
        assert!(spec["paths"][format!("{prefix}/api/nodes")]["get"]["responses"]["200"]["content"]["application/json"].is_object());
        assert!(spec["paths"][format!("{prefix}/views/nodes")]["get"]["responses"]["200"]["content"]["text/html"].is_object());
    }
    let (url, stop, server) = serve(api.router()).await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let get = |path| client.get(format!("{url}{path}")).bearer_auth("operator");
    for path in ["/_wolverine/api/nodes", "/internal/diagnostics/views/nodes"] {
        assert_eq!(
            client
                .get(format!("{url}{path}"))
                .send()
                .await
                .unwrap()
                .status(),
            401
        );
        for denied in ["inspector", "member"] {
            assert_eq!(
                client
                    .get(format!("{url}{path}"))
                    .bearer_auth(denied)
                    .send()
                    .await
                    .unwrap()
                    .status(),
                403
            );
        }
        let post = client
            .post(format!("{url}{path}"))
            .bearer_auth("operator")
            .send()
            .await
            .unwrap();
        assert_eq!(post.status(), 405);
        assert_eq!(post.headers()["allow"], "GET");
        let head = client
            .head(format!("{url}{path}"))
            .bearer_auth("operator")
            .send()
            .await
            .unwrap();
        assert_eq!(head.status(), 405);
        assert_eq!(head.headers()["allow"], "GET");
    }
    assert_eq!(get("/_wolverine/nodes").send().await.unwrap().status(), 404);
    let mut snapshot = None;
    for path in ["/_wolverine/api/nodes", "/internal/diagnostics/api/nodes"] {
        let response = get(path).send().await.unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(response.headers()["content-type"], "application/json");
        assert_eq!(response.headers()["cache-control"], "no-store");
        let data = response.json::<Value>().await.unwrap();
        assert_eq!(data.as_array().unwrap().len(), 3);
        assert_eq!(data[0]["nodeId"], first_id.to_string());
        assert_eq!(data[0]["assignedNodeNumber"], first_number);
        assert_eq!(data[0]["leader"], true);
        let mut agents = data[0]["activeAgents"]
            .as_array()
            .unwrap()
            .iter()
            .map(|value| value.as_str().unwrap())
            .collect::<Vec<_>>();
        agents.sort_unstable();
        assert_eq!(agents, ["_leader", "delivery"]);
        assert_eq!(data[1]["nodeId"], second_id.to_string());
        assert_eq!(data[1]["assignedNodeNumber"], second_number);
        assert_eq!(data[1]["leader"], false);
        assert_eq!(data[1]["activeAgents"], json!([]));
        assert_eq!(data[2]["nodeId"], legacy.instance().to_string());
        assert!(data[2]["assignedNodeNumber"].is_null());
        let started = data[0]["started"]
            .as_str()
            .unwrap()
            .parse::<DateTime<Utc>>()
            .unwrap();
        let heartbeat = data[0]["lastHealthCheck"]
            .as_str()
            .unwrap()
            .parse::<DateTime<Utc>>()
            .unwrap();
        assert!(before <= started && started < heartbeat);
        assert!(!data.to_string().contains("other-namespace"));
        if let Some(previous) = snapshot.replace(data.clone()) {
            assert_eq!(data, previous);
        }
    }

    let total = get("/_wolverine/views/nodes").send().await.unwrap();
    assert_eq!(total.status(), 200);
    assert_eq!(total.headers()["content-type"], "text/html; charset=utf-8");
    assert_eq!(total.headers()["cache-control"], "no-store");
    let total = total.text().await.unwrap();
    assert!(total.contains(&format!("<td>{first_number} (leader)</td>")));
    assert!(total.contains("<td>&lt;first&amp;&gt;</td>"));
    assert!(
        total.contains("<td>_leader, delivery</td>")
            || total.contains("<td>delivery, _leader</td>")
    );
    assert!(total.contains("<td>None</td>"));
    assert!(!total.contains("Database Name"));
    assert!(total.contains("<tr><td>2</td><td>2</td><td>3</td><td>1</td><td>1</td></tr>"));
    let tenants = get("/internal/diagnostics/views/nodes?tenant=unlisted")
        .header("x-tenant", "unlisted")
        .send()
        .await
        .unwrap();
    assert_eq!(tenants.status(), 200);
    assert_eq!(
        tenants.headers()["content-type"],
        "text/html; charset=utf-8"
    );
    let tenants = tenants.text().await.unwrap();
    assert!(tenants.contains("<tr><td>alpha &lt;db&gt;</td><td>alpha</td><td>1</td><td>1</td><td>2</td><td>1</td><td>1</td></tr>"));
    assert!(tenants.contains(
        "<tr><td>beta db</td><td>beta</td><td>1</td><td>0</td><td>1</td><td>0</td><td>0</td></tr>"
    ));
    assert!(!tenants.contains("unlisted"));
    assert!(!total.contains("fixture-payload-is-private"));

    cluster.release(&leader).await.unwrap();
    cluster.release(&delivery).await.unwrap();
    cluster.acquire_leadership(&second).await.unwrap().unwrap();
    let changed = get("/_wolverine/api/nodes")
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(changed[0]["activeAgents"], json!([]));
    assert_eq!(changed[0]["leader"], false);
    assert_eq!(changed[1]["leader"], true);
    stop.send(()).unwrap();
    server.await.unwrap();
}

struct CancelWitness(Option<Arc<Notify>>);

impl Drop for CancelWitness {
    fn drop(&mut self) {
        if let Some(signal) = &self.0 {
            signal.notify_one();
        }
    }
}

#[sqlx::test(migrations = false)]
#[ignore = "requires a disposable PostgreSQL cluster via DATABASE_URL"]
async fn disconnected_admin_reads_drop_pending_work_and_listener_recovers(pool: PgPool) {
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    let cluster = cluster(&pool, "admin-cancellation").await;
    cluster.register("live", &["worker"]).await.unwrap();
    let mut builder = app();
    builder
        .admin_diagnostics(cluster, AdminStorage::Total(store), authorize)
        .unwrap();
    let canceled = Arc::new(Notify::new());
    let router = builder.build().router().layer(middleware::from_fn({
        let canceled = Arc::clone(&canceled);
        move |request: Request, next: Next| {
            let signal = request
                .headers()
                .contains_key("x-fixture-cancel")
                .then(|| Arc::clone(&canceled));
            async move {
                let mut witness = CancelWitness(signal);
                let response: Response = next.run(request).await;
                witness.0 = None;
                response
            }
        }
    }));
    let (url, stop, server) = serve(router).await;
    let client = reqwest::Client::builder()
        .http2_prior_knowledge()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    for (path, table, lock_sql) in [
        (
            "/_wolverine/api/nodes",
            "raddle_cluster_members",
            "LOCK TABLE raddle_cluster_members IN ACCESS EXCLUSIVE MODE",
        ),
        (
            "/_wolverine/views/nodes",
            "raddle_jobs",
            "LOCK TABLE raddle_jobs IN ACCESS EXCLUSIVE MODE",
        ),
    ] {
        let mut blocked = pool.begin().await.unwrap();
        sqlx::query(lock_sql).execute(&mut *blocked).await.unwrap();
        let request = tokio::spawn(
            client
                .get(format!("{url}{path}"))
                .bearer_auth("operator")
                .header("x-fixture-cancel", "1")
                .send(),
        );
        tokio::time::timeout(Duration::from_millis(1500), async {
            loop {
                let waiting: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT FROM pg_locks WHERE relation = to_regclass($1) AND NOT granted
                     AND database = (SELECT oid FROM pg_database WHERE datname = current_database()))",
                )
                .bind(table).fetch_one(&pool).await.unwrap();
                if waiting {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }).await.unwrap();
        request.abort();
        assert!(request.await.unwrap_err().is_cancelled());
        tokio::time::timeout(Duration::from_secs(1), canceled.notified())
            .await
            .unwrap();
        blocked.rollback().await.unwrap();
        let healthy = client
            .get(format!("{url}{path}"))
            .bearer_auth("operator")
            .send()
            .await
            .unwrap();
        assert_eq!(healthy.version(), reqwest::Version::HTTP_2);
        assert_eq!(healthy.status(), 200);
        assert!(healthy.text().await.unwrap().contains("live"));
    }
    stop.send(()).unwrap();
    server.await.unwrap();
}
