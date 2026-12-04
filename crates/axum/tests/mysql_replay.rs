//! Loopback HTTP against an owned MariaDB fixture.
#![cfg(feature = "mysql-replay")]
#![allow(clippy::unwrap_used)]

#[path = "mysql_replay/retention.rs"]
mod retention;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::http::{HeaderMap, StatusCode};
use raddle::RuntimeBuilder;
use raddle_axum::native::{
    BodyMode, Endpoint, EndpointContext, EndpointContract, EndpointOutput, EndpointRegistration,
    EndpointResponse, HttpMethod, MySqlReplayMode, MySqlReplayPolicy, NativeApiBuilder, Problem,
    RequestInput, ResponseKind,
};
use raddle_axum::{ApiError, Permission, Principal};
use raddle_mysql::Store;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use sqlx::{MySqlPool, mysql::MySqlConnectOptions};
use tokio::sync::{Notify, oneshot};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use uuid::Uuid;

fn auth(headers: &HeaderMap) -> Result<Principal, ApiError> {
    match headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
    {
        Some("Bearer first") => Principal::try_new("north", "alice", [Permission::Invoke]),
        Some("Bearer other-tenant") => Principal::try_new("south", "alice", [Permission::Invoke]),
        Some("Bearer other-subject") => Principal::try_new("north", "bob", [Permission::Invoke]),
        _ => Err(ApiError::unauthorized()),
    }
}

#[derive(Deserialize)]
struct Order {
    quantity: u32,
}

#[derive(Serialize, JsonSchema)]
struct Receipt {
    id: u64,
    quantity: u32,
    tenant: String,
}

#[derive(Default)]
struct Gate {
    calls: AtomicUsize,
    entered: Notify,
    duplicate_authorized: Notify,
    release: Notify,
}

struct CreateOrder<const ROUTE: u8>(Arc<Gate>);

impl<const ROUTE: u8> Endpoint for CreateOrder<ROUTE> {
    type Input = Order;
    type Resource = Receipt;
    type Error = Problem;

    async fn bind(&self, input: &mut RequestInput) -> Result<Order, Problem> {
        input.json().await?.ok_or_else(|| Problem::invalid("body"))
    }

    async fn authorize(&self, context: &mut EndpointContext, _: &Order) -> Result<(), Problem> {
        if context.headers.contains_key("x-fixture-duplicate") {
            self.0.duplicate_authorized.notify_one();
        }
        Ok(())
    }

    async fn handle(
        &self,
        context: &mut EndpointContext,
        order: Order,
    ) -> Result<EndpointOutput<Receipt>, Problem> {
        self.0.calls.fetch_add(1, Ordering::SeqCst);
        let tenant = context.principal().unwrap().tenant().to_owned();
        let write = sqlx::query("INSERT INTO http_orders (tenant, quantity) VALUES (?, ?)")
            .bind(&tenant)
            .bind(order.quantity)
            .execute(context.mysql_connection()?)
            .await
            .map_err(|_| Problem::new(StatusCode::INTERNAL_SERVER_ERROR))?;
        if order.quantity == 7 {
            self.0.entered.notify_one();
            self.0.release.notified().await;
        }
        if order.quantity == 0 || context.headers.contains_key("x-fixture-refuse") {
            return Err(Problem::new(StatusCode::UNPROCESSABLE_ENTITY));
        }
        context
            .response_headers
            .insert("x-first-only", "live".parse().unwrap());
        let id = write.last_insert_id();
        Ok(EndpointResponse::Created {
            location: format!("/orders/{id}"),
            resource: Some(Receipt {
                id,
                quantity: order.quantity,
                tenant,
            }),
        }
        .into())
    }

    fn map_error(&self, error: Problem) -> Problem {
        error
    }

    async fn after_commit(&self, context: &mut EndpointContext) -> Result<(), Problem> {
        if context.headers.contains_key("x-fixture-fail-after-commit") {
            return Err(Problem::new(StatusCode::INTERNAL_SERVER_ERROR));
        }
        Ok(())
    }
}

fn registration<const ROUTE: u8>(
    runtime: &mut RuntimeBuilder,
    store: Store,
    gate: Arc<Gate>,
    path: &str,
    name: &str,
    mode: MySqlReplayMode,
) -> EndpointRegistration<CreateOrder<ROUTE>> {
    let mut contract = EndpointContract::new(HttpMethod::Post, path, name);
    contract.body = BodyMode::Json {
        optional: false,
        max_bytes: 4096,
    };
    contract.responses = vec![ResponseKind::Created];
    let policy = MySqlReplayPolicy { store };
    if mode == MySqlReplayMode::Atomic {
        EndpointRegistration::prepare_with_mysql_replay(
            runtime,
            contract,
            CreateOrder(gate),
            policy,
        )
    } else {
        EndpointRegistration::prepare_with_mysql_replay_mode(
            runtime,
            contract,
            CreateOrder(gate),
            policy,
            mode,
        )
    }
    .unwrap()
}

struct Server {
    url: String,
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

impl Server {
    async fn start(store: Store, gate: Arc<Gate>, mode: MySqlReplayMode) -> Self {
        let mut runtime = RuntimeBuilder::default();
        let order = registration::<1>(
            &mut runtime,
            store.clone(),
            gate.clone(),
            "/orders",
            "create-order",
            mode,
        );
        let quote = registration::<2>(&mut runtime, store, gate, "/quotes", "create-quote", mode);
        let mut builder = NativeApiBuilder::new(runtime.build(), auth);
        builder.endpoint(order).unwrap().endpoint(quote).unwrap();
        let router = builder.build().router();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(async {
                    let _ = stopped.await;
                })
                .await
                .unwrap();
        });
        Self { url, stop, task }
    }

    async fn close(self) {
        self.stop.send(()).unwrap();
        timeout(Duration::from_secs(5), self.task)
            .await
            .unwrap()
            .unwrap();
    }
}

fn order(
    client: &reqwest::Client,
    server: &Server,
    path: &str,
    token: &str,
    key: &str,
    body: &str,
) -> reqwest::RequestBuilder {
    client
        .post(format!("{}{path}", server.url))
        .bearer_auth(token)
        .header("idempotency-key", key)
        .header("content-type", "application/json")
        .body(body.to_owned())
}

#[derive(Debug, PartialEq, Eq)]
struct Reply {
    status: StatusCode,
    content_type: String,
    location: String,
    body: Vec<u8>,
}

async fn reply(response: reqwest::Response) -> Reply {
    Reply {
        status: response.status(),
        content_type: response.headers()["content-type"].to_str().unwrap().into(),
        location: response.headers()["location"].to_str().unwrap().into(),
        body: response.bytes().await.unwrap().to_vec(),
    }
}

async fn counts(pool: &MySqlPool) -> (i64, i64) {
    sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM http_orders),
                (SELECT COUNT(*) FROM raddle_mysql_stored_responses)",
    )
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn database() -> (MySqlPool, MySqlConnectOptions, String) {
    let options = MySqlConnectOptions::new()
        .socket(std::env::var("RADDLE_MARIADB_SOCKET").unwrap())
        .username(&std::env::var("USER").unwrap());
    let admin = MySqlPool::connect_with(options.clone()).await.unwrap();
    let (version, socket_only): (String, i32) =
        sqlx::query_as("SELECT VERSION(), @@skip_networking")
            .fetch_one(&admin)
            .await
            .unwrap();
    assert!(version.starts_with("13.1.2-MariaDB"), "{version}");
    assert_eq!(socket_only, 1);
    let database = format!("raddle_http_{}", Uuid::new_v4().simple());
    sqlx::query(&format!("CREATE DATABASE `{database}`"))
        .execute(&admin)
        .await
        .unwrap();
    let options = options.database(&database);
    let pool = MySqlPool::connect_with(options.clone()).await.unwrap();
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    sqlx::query(
        "CREATE TABLE http_orders (
            id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
            tenant VARBINARY(128) NOT NULL, quantity INT UNSIGNED NOT NULL
        ) ENGINE=InnoDB",
    )
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;
    (admin, options, database)
}

async fn drop_database(admin: MySqlPool, database: &str) {
    sqlx::query(&format!("DROP DATABASE `{database}`"))
        .execute(&admin)
        .await
        .unwrap();
    admin.close().await;
}

fn loopback_client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(8))
        .build()
        .unwrap()
}

#[tokio::test]
#[ignore = "requires a dedicated MariaDB 13.1.2 Unix socket"]
async fn mysql_registered_http_route_replays_original_response_after_reopen() {
    let (admin, options, database) = database().await;
    let pool = MySqlPool::connect_with(options.clone()).await.unwrap();
    let client = loopback_client();
    let gate = Arc::new(Gate::default());
    let server = Server::start(
        Store::new(pool.clone()),
        gate.clone(),
        MySqlReplayMode::Atomic,
    )
    .await;
    let response = order(
        &client,
        &server,
        "/orders",
        "first",
        "one",
        r#"{"quantity":3}"#,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(response.headers()["x-first-only"], "live");
    let first = reply(response).await;
    assert_eq!(first.status, StatusCode::CREATED);
    assert_eq!(first.content_type, "application/json");
    assert_eq!(first.location, "/orders/1");
    assert_eq!(first.body, br#"{"id":1,"quantity":3,"tenant":"north"}"#);
    assert_eq!(counts(&pool).await, (1, 1));
    server.close().await;
    pool.close().await;

    let pool = MySqlPool::connect_with(options).await.unwrap();
    let server = Server::start(
        Store::new(pool.clone()),
        gate.clone(),
        MySqlReplayMode::Atomic,
    )
    .await;
    let response = order(
        &client,
        &server,
        "/orders",
        "first",
        "one",
        r#"{"quantity":3}"#,
    )
    .send()
    .await
    .unwrap();
    assert!(!response.headers().contains_key("x-first-only"));
    assert_eq!(reply(response).await, first);
    for (path, body) in [
        ("/orders", r#"{"quantity":4}"#),
        ("/orders?tag=other", r#"{"quantity":3}"#),
    ] {
        let changed = order(&client, &server, path, "first", "one", body)
            .send()
            .await
            .unwrap();
        assert_eq!(changed.status(), StatusCode::UNPROCESSABLE_ENTITY);
        assert!(!changed.headers().contains_key("location"));
    }
    let unauthorized = order(
        &client,
        &server,
        "/orders",
        "unknown",
        "one",
        r#"{"quantity":3}"#,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(counts(&pool).await, (1, 1));
    println!("reopen: 201, original JSON and Location; changed body/query: 422; unauthorized: 401");

    for (path, token) in [
        ("/orders", "other-tenant"),
        ("/orders", "other-subject"),
        ("/quotes", "first"),
    ] {
        let independent = reply(
            order(&client, &server, path, token, "one", r#"{"quantity":3}"#)
                .send()
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(independent.status, StatusCode::CREATED);
        assert_ne!(independent.location, first.location);
    }
    let refused = order(
        &client,
        &server,
        "/orders",
        "first",
        "retry",
        r#"{"quantity":0}"#,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(refused.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(counts(&pool).await, (4, 4));
    let retried = order(
        &client,
        &server,
        "/orders",
        "first",
        "retry",
        r#"{"quantity":1}"#,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(retried.status(), StatusCode::CREATED);
    assert_eq!(counts(&pool).await, (5, 5));

    let race = || {
        order(
            &client,
            &server,
            "/orders",
            "first",
            "race",
            r#"{"quantity":7}"#,
        )
    };
    let leader = tokio::spawn(race().send());
    timeout(Duration::from_secs(3), gate.entered.notified())
        .await
        .unwrap();
    let mut follower = tokio::spawn(race().header("x-fixture-duplicate", "yes").send());
    timeout(Duration::from_secs(3), gate.duplicate_authorized.notified())
        .await
        .unwrap();
    assert!(
        timeout(Duration::from_millis(200), &mut follower)
            .await
            .is_err()
    );
    assert_eq!(counts(&pool).await, (5, 5));
    gate.release.notify_one();
    let leader = reply(leader.await.unwrap().unwrap()).await;
    let follower = reply(follower.await.unwrap().unwrap()).await;
    assert_eq!(leader.status, StatusCode::CREATED);
    assert_eq!(leader, follower);
    assert_eq!(counts(&pool).await, (6, 6));
    let unchanged = order(
        &client,
        &server,
        "/orders",
        "first",
        "one",
        r#"{"quantity":3}"#,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(reply(unchanged).await, first);
    assert_eq!(counts(&pool).await, (6, 6));
    println!(
        "in-flight duplicate waited and returned 201 with the winner's JSON and Location; one write"
    );

    server.close().await;
    pool.close().await;
    drop_database(admin, &database).await;
}

#[tokio::test]
#[ignore = "requires a dedicated MariaDB 13.1.2 Unix socket"]
async fn mysql_separate_claim_visible_to_http_duplicates_before_commit() {
    let (admin, options, database) = database().await;
    let pool = MySqlPool::connect_with(options.clone()).await.unwrap();
    let gate = Arc::new(Gate::default());
    let client = loopback_client();
    let mode = MySqlReplayMode::SeparateClaim;
    let server = Server::start(Store::new(pool.clone()), gate.clone(), mode).await;
    let submit = |key, body| order(&client, &server, "/orders", "first", key, body);
    let original = r#"{"quantity":7}"#;
    let winner = tokio::spawn(submit("pending", original).send());
    timeout(Duration::from_secs(3), gate.entered.notified())
        .await
        .unwrap();

    let unanswered: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM raddle_mysql_stored_responses
         WHERE request_key='pending' AND response IS NULL AND claim_token IS NOT NULL",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(unanswered, 1);
    assert_eq!(counts(&pool).await, (0, 1));
    let duplicate = timeout(Duration::from_secs(3), submit("pending", original).send())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(duplicate.status(), StatusCode::CONFLICT);
    assert!(!duplicate.headers().contains_key("location"));
    let mismatch = submit("pending", r#"{"quantity":8}"#).send().await.unwrap();
    assert_eq!(mismatch.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let unauthorized = order(&client, &server, "/orders", "unknown", "pending", original)
        .send()
        .await
        .unwrap();
    assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(gate.calls.load(Ordering::SeqCst), 1);
    assert_eq!(counts(&pool).await, (0, 1));
    println!(
        "winner held after writing: visible unanswered claim, no visible effect; matching request 409, mismatch 422, unauthorized 401; handler calls=1"
    );

    gate.release.notify_one();
    let first = reply(winner.await.unwrap().unwrap()).await;
    assert_eq!(first.status, StatusCode::CREATED);
    assert_eq!(first.location, "/orders/1");
    assert_eq!(first.body, br#"{"id":1,"quantity":7,"tenant":"north"}"#);
    assert_eq!(
        reply(submit("pending", original).send().await.unwrap()).await,
        first
    );
    assert_eq!(gate.calls.load(Ordering::SeqCst), 1);
    assert_eq!(counts(&pool).await, (1, 1));

    for (path, token) in [
        ("/orders", "other-tenant"),
        ("/orders", "other-subject"),
        ("/quotes", "first"),
    ] {
        let independent = reply(
            order(
                &client,
                &server,
                path,
                token,
                "pending",
                r#"{"quantity":3}"#,
            )
            .send()
            .await
            .unwrap(),
        )
        .await;
        assert_eq!(independent.status, StatusCode::CREATED);
        assert_ne!(independent.location, first.location);
    }
    let refused = submit("retry", r#"{"quantity":0}"#).send().await.unwrap();
    assert_eq!(refused.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(counts(&pool).await, (4, 4));
    let retried = submit("retry", r#"{"quantity":1}"#).send().await.unwrap();
    assert_eq!(retried.status(), StatusCode::CREATED);
    assert_eq!(counts(&pool).await, (5, 5));

    let interrupted = submit("interrupted", r#"{"quantity":2}"#)
        .header("x-fixture-fail-after-commit", "yes")
        .send()
        .await
        .unwrap();
    assert_eq!(interrupted.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(counts(&pool).await, (6, 6));
    let calls = gate.calls.load(Ordering::SeqCst);
    server.close().await;
    pool.close().await;

    let pool = MySqlPool::connect_with(options).await.unwrap();
    for mode in [MySqlReplayMode::SeparateClaim, MySqlReplayMode::Atomic] {
        let server = Server::start(Store::new(pool.clone()), gate.clone(), mode).await;
        let pending = order(
            &client,
            &server,
            "/orders",
            "first",
            "interrupted",
            r#"{"quantity":2}"#,
        )
        .send()
        .await
        .unwrap();
        assert_eq!(pending.status(), StatusCode::CONFLICT);
        let completed = order(&client, &server, "/orders", "first", "pending", original)
            .send()
            .await
            .unwrap();
        assert_eq!(reply(completed).await, first);
        assert_eq!(gate.calls.load(Ordering::SeqCst), calls);
        server.close().await;
    }
    assert_eq!(counts(&pool).await, (6, 6));
    println!(
        "winner recorded 201 with original JSON and Location; refusal released its key; postcommit failure retained 409 across reopen in both modes"
    );
    pool.close().await;
    drop_database(admin, &database).await;
}
