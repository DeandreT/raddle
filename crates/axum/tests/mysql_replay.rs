//! Loopback HTTP against an owned MariaDB fixture.
#![cfg(feature = "mysql-replay")]
#![allow(clippy::unwrap_used)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::{sync::Arc, time::Duration};

use axum::http::{HeaderMap, StatusCode};
use raddle::RuntimeBuilder;
use raddle_axum::native::{
    BodyMode, Endpoint, EndpointContext, EndpointContract, EndpointOutput, EndpointRegistration,
    EndpointResponse, HttpMethod, MySqlReplayPolicy, NativeApiBuilder, Problem, RequestInput,
    ResponseKind,
};
use raddle_axum::{ApiError, Permission, Principal};
use raddle_mysql::Store;
use raddle_mysql::responses::ResponseRetention;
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
    separate: bool,
    commits: AtomicUsize,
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
        let tenant = context.tenant().unwrap().to_owned();
        let write = sqlx::query("INSERT INTO http_orders (tenant, quantity) VALUES (?, ?)")
            .bind(&tenant)
            .bind(order.quantity)
            .execute(context.mysql_connection()?)
            .await
            .map_err(|_| Problem::new(StatusCode::INTERNAL_SERVER_ERROR))?;
        if order.quantity == 7
            && context.principal().unwrap().subject() == "alice"
            && !context.headers.contains_key("x-fixture-reclaim")
        {
            self.0.entered.notify_one();
            timeout(Duration::from_secs(6), self.0.release.notified())
                .await
                .map_err(|_| Problem::new(StatusCode::GATEWAY_TIMEOUT))?;
        }
        if order.quantity == 0 {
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
        self.0.commits.fetch_add(1, Ordering::SeqCst);
        if context.headers.contains_key("x-fail-after-commit") {
            return Err(Problem::new(StatusCode::SERVICE_UNAVAILABLE));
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
) -> EndpointRegistration<CreateOrder<ROUTE>> {
    let mut contract = EndpointContract::new(HttpMethod::Post, path, name);
    contract.body = BodyMode::Json {
        optional: false,
        max_bytes: 4096,
    };
    contract.responses = vec![ResponseKind::Created];
    if gate.separate {
        return EndpointRegistration::prepare_with_mysql_claims(
            runtime,
            contract,
            CreateOrder(gate),
            MySqlReplayPolicy { store },
            ResponseRetention::new(Duration::from_secs(300)).unwrap(),
        )
        .unwrap();
    }
    EndpointRegistration::prepare_with_mysql_replay(
        runtime,
        contract,
        CreateOrder(gate),
        MySqlReplayPolicy { store },
    )
    .unwrap()
}

struct Server {
    url: String,
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

impl Server {
    async fn start(store: Store, gate: Arc<Gate>) -> Self {
        let capability = if gate.separate {
            raddle_axum::native::HttpReplayCapability::SeparateClaim
        } else {
            raddle_axum::native::HttpReplayCapability::SameTransaction
        };
        let mut runtime = RuntimeBuilder::default();
        let order = registration::<1>(
            &mut runtime,
            store.clone(),
            gate.clone(),
            "/orders",
            "create-order",
        );
        let quote = registration::<2>(&mut runtime, store, gate, "/quotes", "create-quote");
        let mut builder = NativeApiBuilder::new(runtime.build(), auth);
        builder.endpoint(order).unwrap().endpoint(quote).unwrap();
        assert!(
            builder
                .endpoint_descriptors()
                .all(|entry| entry.replay == Some(capability))
        );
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

async fn fixture() -> (MySqlPool, String, MySqlConnectOptions, MySqlPool) {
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
    (admin, database, options, pool)
}

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(8))
        .build()
        .unwrap()
}

#[tokio::test]
#[ignore = "requires a dedicated MariaDB 13.1.2 Unix socket"]
async fn mysql_registered_http_route_replays_original_response_after_reopen() {
    let (admin, database, options, pool) = fixture().await;
    let store = Store::new(pool.clone());
    let client = client();
    let gate = Arc::new(Gate::default());
    let server = Server::start(store, gate.clone()).await;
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
    let server = Server::start(Store::new(pool.clone()), gate.clone()).await;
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
    sqlx::query(&format!("DROP DATABASE `{database}`"))
        .execute(&admin)
        .await
        .unwrap();
    admin.close().await;
}

#[tokio::test]
#[ignore = "requires a dedicated MariaDB 13.1.2 Unix socket"]
async fn visible_claim_fences_stale_mounted_work_and_replays_only_the_winner() {
    let (admin, database, options, pool) = fixture().await;
    let client = client();
    let gate = Arc::new(Gate {
        separate: true,
        ..Gate::default()
    });
    let server = Server::start(Store::new(pool.clone()), gate.clone()).await;
    let post = |key: &str, quantity: u32| {
        order(
            &client,
            &server,
            "/orders",
            "first",
            key,
            &format!(r#"{{"quantity":{quantity}}}"#),
        )
    };
    let stale = tokio::spawn(post("race", 7).send());
    timeout(Duration::from_secs(5), gate.entered.notified())
        .await
        .unwrap();
    assert_eq!(counts(&pool).await, (0, 0));
    assert_eq!(
        post("race", 7).send().await.unwrap().status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        post("race", 8).send().await.unwrap().status(),
        StatusCode::UNPROCESSABLE_ENTITY
    );
    // Age only this disposable claim while its original INSERT is uncommitted.
    assert_eq!(
        sqlx::query(
            "UPDATE raddle_mysql_response_claims
        SET expires_at=UTC_TIMESTAMP(6)-INTERVAL 1 SECOND
        WHERE request_key='race' AND work_committed=FALSE AND response IS NULL"
        )
        .execute(&pool)
        .await
        .unwrap()
        .rows_affected(),
        1
    );
    let winner = reply(
        post("race", 7)
            .header("x-fixture-reclaim", "yes")
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(winner.status, StatusCode::CREATED);
    gate.release.notify_one();
    assert_eq!(
        stale.await.unwrap().unwrap().status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(counts(&pool).await, (1, 0));
    let id: u64 = sqlx::query_scalar("SELECT id FROM http_orders")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(winner.location, format!("/orders/{id}"));
    assert_eq!(reply(post("race", 7).send().await.unwrap()).await, winner);

    assert_eq!(
        post("refuse", 0).send().await.unwrap().status(),
        StatusCode::UNPROCESSABLE_ENTITY
    );
    assert_eq!(counts(&pool).await, (1, 0));
    assert_eq!(
        post("refuse", 2).send().await.unwrap().status(),
        StatusCode::CREATED
    );
    assert_eq!(
        post("lost", 3)
            .header("x-fail-after-commit", "yes")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        post("lost", 3).send().await.unwrap().status(),
        StatusCode::CONFLICT
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM raddle_mysql_response_claims
        WHERE request_key='lost' AND work_committed=TRUE AND response IS NULL"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        1
    );
    assert_eq!(counts(&pool).await, (3, 0));
    server.close().await;
    pool.close().await;

    let pool = MySqlPool::connect_with(options).await.unwrap();
    let atomic = Server::start(Store::new(pool.clone()), Arc::new(Gate::default())).await;
    for (key, quantity, status) in [
        ("race", 7, StatusCode::CONFLICT),
        ("legacy", 4, StatusCode::CREATED),
    ] {
        assert_eq!(
            order(
                &client,
                &atomic,
                "/orders",
                "first",
                key,
                &format!(r#"{{"quantity":{quantity}}}"#)
            )
            .send()
            .await
            .unwrap()
            .status(),
            status
        );
    }
    atomic.close().await;
    let server = Server::start(Store::new(pool.clone()), gate).await;
    assert_eq!(
        order(
            &client,
            &server,
            "/orders",
            "first",
            "legacy",
            r#"{"quantity":4}"#
        )
        .send()
        .await
        .unwrap()
        .status(),
        StatusCode::CONFLICT
    );
    let replay = order(
        &client,
        &server,
        "/orders",
        "first",
        "race",
        r#"{"quantity":7}"#,
    )
    .send()
    .await
    .unwrap();
    assert!(!replay.headers().contains_key("x-first-only"));
    assert_eq!(reply(replay).await, winner);
    assert_eq!(counts(&pool).await, (4, 1));
    for (path, token) in [
        ("/orders", "other-tenant"),
        ("/orders", "other-subject"),
        ("/quotes", "first"),
    ] {
        assert_eq!(
            order(&client, &server, path, token, "race", r#"{"quantity":5}"#)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::CREATED
        );
    }
    assert_eq!(counts(&pool).await, (7, 1));
    let store = Store::new(pool.clone());
    assert_eq!(store.prune_response_claims(1).await.unwrap(), 0);
    assert_eq!(
        sqlx::query(
            "UPDATE raddle_mysql_response_claims
        SET expires_at=UTC_TIMESTAMP(6)-INTERVAL 1 SECOND WHERE request_key IN ('lost','refuse')"
        )
        .execute(&pool)
        .await
        .unwrap()
        .rows_affected(),
        2
    );
    for expected in [1, 1, 0, 0] {
        assert_eq!(store.prune_response_claims(1).await.unwrap(), expected);
    }
    assert_eq!(counts(&pool).await, (7, 1));
    let replay = order(
        &client,
        &server,
        "/orders",
        "first",
        "race",
        r#"{"quantity":7}"#,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(reply(replay).await, winner);
    let reused = order(
        &client,
        &server,
        "/orders",
        "first",
        "refuse",
        r#"{"quantity":9}"#,
    )
    .send()
    .await
    .unwrap();
    assert_eq!(reused.status(), StatusCode::CREATED);
    assert_eq!(counts(&pool).await, (8, 1));
    server.close().await;
    pool.close().await;
    sqlx::query(&format!("DROP DATABASE `{database}`"))
        .execute(&admin)
        .await
        .unwrap();
    admin.close().await;
}

fn created(id: u64, quantity: u32) -> Reply {
    Reply {
        status: StatusCode::CREATED,
        content_type: "application/json".into(),
        location: format!("/orders/{id}"),
        body: format!(r#"{{"id":{id},"quantity":{quantity},"tenant":"north"}}"#).into_bytes(),
    }
}

async fn effects(pool: &MySqlPool, quantity: u32) -> Vec<u64> {
    sqlx::query_scalar("SELECT id FROM http_orders WHERE tenant='north' AND quantity=? ORDER BY id")
        .bind(quantity)
        .fetch_all(pool)
        .await
        .unwrap()
}

async fn subjects(gate: Arc<Gate>) {
    let (admin, database, options, pool) = fixture().await;
    let client = client();
    let server = Server::start(Store::new(pool.clone()), gate.clone()).await;
    let post = |server: &Server, token: &str| {
        order(
            &client,
            server,
            "/orders",
            token,
            "shared",
            r#"{"quantity":7}"#,
        )
    };
    // Alice's INSERT is still uncommitted. Bob must finish before we release her.
    let (alice, (bob, bob_id)) = tokio::join!(post(&server, "first").send(), async {
        timeout(Duration::from_secs(3), gate.entered.notified())
            .await
            .unwrap();
        let bob = reply(post(&server, "other-subject").send().await.unwrap()).await;
        let ids = effects(&pool, 7).await;
        assert_eq!(ids.len(), 1);
        assert_eq!(bob, created(ids[0], 7));
        gate.release.notify_one();
        (bob, ids[0])
    });
    let alice = reply(alice.unwrap()).await;
    let ids = effects(&pool, 7).await;
    assert_eq!(ids.len(), 2);
    let alice_id = *ids.iter().find(|&&id| id != bob_id).unwrap();
    assert!(ids.contains(&bob_id));
    assert_eq!(alice, created(alice_id, 7));
    assert_eq!(counts(&pool).await.0, 2);
    server.close().await;
    pool.close().await;

    let pool = MySqlPool::connect_with(options).await.unwrap();
    let server = Server::start(Store::new(pool.clone()), gate.clone()).await;
    for (token, expected) in [("first", alice), ("other-subject", bob)] {
        let replay = post(&server, token).send().await.unwrap();
        assert!(!replay.headers().contains_key("x-first-only"));
        assert_eq!(reply(replay).await, expected);
    }
    assert_eq!(effects(&pool, 7).await, ids);
    assert_eq!(counts(&pool).await.0, 2);
    assert_eq!(gate.commits.load(Ordering::SeqCst), 2);
    server.close().await;
    pool.close().await;
    sqlx::query(&format!("DROP DATABASE `{database}`"))
        .execute(&admin)
        .await
        .unwrap();
    admin.close().await;
}

#[tokio::test]
#[ignore = "requires a dedicated MariaDB 13.1.2 Unix socket"]
async fn atomic_subjects_commit_independently_and_replay_their_own_answers_after_reopen() {
    timeout(Duration::from_secs(60), subjects(Arc::new(Gate::default())))
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires a dedicated MariaDB 13.1.2 Unix socket"]
async fn atomic_hook_failure_keeps_the_committed_answer_without_repeating_work() {
    timeout(Duration::from_secs(60), async {
        let (admin, database, options, pool) = fixture().await;
        let client = client();
        let gate = Arc::new(Gate::default());
        let post = |server: &Server, quantity: u32| {
            order(
                &client,
                server,
                "/orders",
                "first",
                "hook",
                &format!(r#"{{"quantity":{quantity}}}"#),
            )
            .header("x-fail-after-commit", "yes")
        };
        let server = Server::start(Store::new(pool.clone()), gate.clone()).await;
        let failed = post(&server, 3).send().await.unwrap();
        assert_eq!(failed.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(failed.headers()["content-type"], "application/problem+json");
        assert!(!failed.headers().contains_key("location"));
        assert!(!failed.headers().contains_key("x-first-only"));
        assert_eq!(
            failed.json::<serde_json::Value>().await.unwrap(),
            serde_json::json!({"type":"about:blank","title":"Service Unavailable","status":503})
        );
        assert_eq!(gate.commits.load(Ordering::SeqCst), 1);
        assert_eq!(counts(&pool).await, (1, 1));
        let ids = effects(&pool, 3).await;
        assert_eq!(ids.len(), 1);
        let stored: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM raddle_mysql_stored_responses
             WHERE tenant='north' AND request_key='hook' AND response IS NOT NULL",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(stored, 1);
        assert_eq!(
            post(&server, 4).send().await.unwrap().status(),
            StatusCode::UNPROCESSABLE_ENTITY
        );
        let retry = post(&server, 3).send().await.unwrap();
        assert!(!retry.headers().contains_key("x-first-only"));
        assert_eq!(reply(retry).await, created(ids[0], 3));
        server.close().await;
        pool.close().await;

        let pool = MySqlPool::connect_with(options).await.unwrap();
        let server = Server::start(Store::new(pool.clone()), gate.clone()).await;
        let replay = post(&server, 3).send().await.unwrap();
        assert!(!replay.headers().contains_key("x-first-only"));
        assert_eq!(reply(replay).await, created(ids[0], 3));
        assert_eq!(effects(&pool, 3).await, ids);
        assert_eq!(counts(&pool).await, (1, 1));
        assert_eq!(gate.commits.load(Ordering::SeqCst), 1);
        server.close().await;
        pool.close().await;
        sqlx::query(&format!("DROP DATABASE `{database}`"))
            .execute(&admin)
            .await
            .unwrap();
        admin.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires a dedicated MariaDB 13.1.2 Unix socket"]
async fn visible_subjects_commit_independently_and_replay_their_own_answers_after_reopen() {
    let gate = Arc::new(Gate {
        separate: true,
        ..Gate::default()
    });
    timeout(Duration::from_secs(60), subjects(gate))
        .await
        .unwrap();
}
