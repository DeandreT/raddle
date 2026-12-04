//! Hosted MySQL response cleanup over real HTTP and an owned MariaDB socket.
#![cfg(feature = "mysql-response-cleanup")]
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::time::Duration;

use axum::http::{HeaderMap, StatusCode};
use raddle::RuntimeBuilder;
use raddle_axum::native::{
    BodyMode, Endpoint, EndpointContext, EndpointContract, EndpointOutput, EndpointRegistration,
    EndpointResponse, HttpMethod, MySqlReplayMode, MySqlReplayPolicy, NativeApiBuilder, Problem,
    RequestInput, ResponseKind, ResponseRetention,
};
use raddle_axum::{ApiError, Permission, Principal};
use raddle_host::{
    Host, MySqlResponseCleanup, RestartPolicy, ServiceState, mysql_response_cleanup,
};
use raddle_mysql::Store;
use serde::Deserialize;
use serde_json::{Value, json};
use sqlx::{
    MySqlConnection, MySqlPool,
    mysql::{MySqlConnectOptions, MySqlPoolOptions},
};
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::time::timeout;
use uuid::Uuid;

const EPOCH: i64 = 1_800_000_000;
const WAIT: Duration = Duration::from_secs(10);

fn authenticate(headers: &HeaderMap) -> Result<Principal, ApiError> {
    let tenant = match headers
        .get("authorization")
        .and_then(|header| header.to_str().ok())
    {
        Some("Bearer north") => "north",
        Some("Bearer south") => "south",
        _ => return Err(ApiError::unauthorized()),
    };
    Principal::try_new(tenant, "host-fixture", [Permission::Invoke])
}

#[derive(Deserialize)]
struct Order {
    quantity: u32,
}

#[derive(Default)]
struct Gate {
    entered: Notify,
    release: Notify,
}

struct PlaceOrder<const ROUTE: u8>(Arc<Gate>);

impl<const ROUTE: u8> Endpoint for PlaceOrder<ROUTE> {
    type Input = Order;
    type Resource = Value;
    type Error = Problem;

    async fn bind(&self, input: &mut RequestInput) -> Result<Order, Problem> {
        input.json().await?.ok_or_else(|| Problem::invalid("body"))
    }

    async fn handle(
        &self,
        context: &mut EndpointContext,
        order: Order,
    ) -> Result<EndpointOutput<Value>, Problem> {
        if order.quantity == 7 {
            self.0.entered.notify_one();
            self.0.release.notified().await;
            return Err(Problem::invalid("quantity"));
        }
        let id = sqlx::query("INSERT INTO http_orders (quantity) VALUES (?)")
            .bind(order.quantity)
            .execute(context.mysql_connection()?)
            .await
            .map_err(|_| Problem::new(StatusCode::INTERNAL_SERVER_ERROR))?
            .last_insert_id();
        Ok(EndpointResponse::Created {
            location: format!("/orders/{id}"),
            resource: Some(json!({"id": id, "quantity": order.quantity})),
        }
        .into())
    }

    fn map_error(&self, error: Problem) -> Problem {
        error
    }
}

fn register<const ROUTE: u8>(
    runtime: &mut RuntimeBuilder,
    store: Store,
    gate: Arc<Gate>,
    path: &str,
    mode: MySqlReplayMode,
) -> EndpointRegistration<PlaceOrder<ROUTE>> {
    let mut contract = EndpointContract::new(HttpMethod::Post, path, &format!("orders-{ROUTE}"));
    contract.body = BodyMode::Json {
        optional: false,
        max_bytes: 4096,
    };
    contract.responses = vec![ResponseKind::Created];
    EndpointRegistration::prepare_with_mysql_replay_mode(
        runtime,
        contract,
        PlaceOrder(gate),
        MySqlReplayPolicy { store },
        mode,
    )
    .unwrap()
}

fn clocked_options(now: &Arc<AtomicI64>) -> MySqlPoolOptions {
    let first = now.clone();
    let reused = now.clone();
    MySqlPoolOptions::new()
        .max_connections(6)
        .after_connect(move |connection, _| {
            let seconds = first.load(Ordering::SeqCst);
            Box::pin(set_clock(connection, seconds))
        })
        .before_acquire(move |connection, _| {
            let seconds = reused.load(Ordering::SeqCst);
            Box::pin(async move {
                set_clock(connection, seconds).await?;
                Ok(true)
            })
        })
}

async fn set_clock(connection: &mut MySqlConnection, seconds: i64) -> Result<(), sqlx::Error> {
    sqlx::query("SET SESSION timestamp = ?")
        .bind(seconds)
        .execute(connection)
        .await?;
    Ok(())
}

async fn database(
    admin: &MySqlPool,
    options: &MySqlConnectOptions,
    now: &Arc<AtomicI64>,
) -> (MySqlPool, MySqlConnectOptions, String) {
    let name = format!("raddle_cleanup_{}", Uuid::new_v4().simple());
    sqlx::query(&format!("CREATE DATABASE `{name}`"))
        .execute(admin)
        .await
        .unwrap();
    let options = options.clone().database(&name);
    let pool = clocked_options(now)
        .connect_with(options.clone())
        .await
        .unwrap();
    Store::new(pool.clone()).migrate().await.unwrap();
    sqlx::query(
        "CREATE TABLE http_orders (
            id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY, quantity INT UNSIGNED NOT NULL
        ) ENGINE=InnoDB",
    )
    .execute(&pool)
    .await
    .unwrap();
    (pool, options, name)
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

#[derive(Debug, Eq, PartialEq)]
struct Reply {
    location: String,
    body: Vec<u8>,
}

async fn created(response: reqwest::Response) -> Reply {
    assert_eq!(response.status(), StatusCode::CREATED);
    Reply {
        location: response.headers()["location"].to_str().unwrap().into(),
        body: response.bytes().await.unwrap().to_vec(),
    }
}

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn hosted_mysql_cleanup_drains_independent_batches_for_one_store() {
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
    let now = Arc::new(AtomicI64::new(EPOCH));
    let (pool, maintenance_options, primary) = database(&admin, &options, &now).await;
    let (control_pool, _, control) = database(&admin, &options, &now).await;
    let store = Store::new(pool.clone());
    let gate = Arc::new(Gate::default());
    let mode = MySqlReplayMode::SeparateClaimWithRetention(
        ResponseRetention::new(Duration::from_secs(5)).unwrap(),
    );
    let mut runtime = RuntimeBuilder::default();
    let owned = register::<1>(&mut runtime, store.clone(), gate.clone(), "/owned", mode);
    let other = register::<2>(
        &mut runtime,
        Store::new(control_pool.clone()),
        gate.clone(),
        "/other",
        mode,
    );
    let indefinite = register::<3>(
        &mut runtime,
        store,
        gate.clone(),
        "/indefinite",
        MySqlReplayMode::Atomic,
    );
    let mut api = NativeApiBuilder::new(runtime.build(), authenticate);
    api.endpoint(owned)
        .unwrap()
        .endpoint(other)
        .unwrap()
        .endpoint(indefinite)
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop_http, stopped_http) = oneshot::channel();
    let http = tokio::spawn(async move {
        axum::serve(listener, api.build().router())
            .with_graceful_shutdown(async {
                let _ = stopped_http.await;
            })
            .await
            .unwrap();
    });
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(WAIT)
        .build()
        .unwrap();
    let order = |path, tenant, key, quantity| {
        client
            .post(format!("http://{address}{path}"))
            .bearer_auth(tenant)
            .header("idempotency-key", key)
            .json(&json!({"quantity": quantity}))
    };
    let answered = created(
        order("/owned", "north", "answered", 3)
            .send()
            .await
            .unwrap(),
    )
    .await;
    let unscoped = created(order("/other", "south", "control", 3).send().await.unwrap()).await;
    let indefinite = created(
        order("/indefinite", "north", "keep", 3)
            .send()
            .await
            .unwrap(),
    )
    .await;
    let pending = tokio::spawn(order("/owned", "south", "unanswered", 7).send());
    timeout(WAIT, gate.entered.notified()).await.unwrap();
    now.store(EPOCH + 4, Ordering::SeqCst);
    let fresh = created(order("/owned", "south", "fresh", 3).send().await.unwrap()).await;
    now.store(EPOCH + 5, Ordering::SeqCst);
    assert_eq!(counts(&pool).await, (3, 4));
    assert_eq!(
        order("/owned", "south", "unanswered", 7)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT,
    );
    assert_eq!(
        created(
            order("/owned", "north", "answered", 3)
                .send()
                .await
                .unwrap()
        )
        .await,
        answered
    );

    // Observe each release after a maintenance transaction. Hold the only
    // maintenance connection between committed pages so the independent HTTP
    // pool can see the first deletion before the second batch even starts.
    let (pages, mut committed) = mpsc::unbounded_channel();
    let next_page = Arc::new(Notify::new());
    let resume = next_page.clone();
    let releases = AtomicUsize::new(0);
    let cleanup_pool = clocked_options(&now)
        .max_connections(1)
        .after_release(move |_, _| {
            let batch = releases.fetch_add(1, Ordering::SeqCst) + 1;
            let _ = pages.send(batch);
            let resume = resume.clone();
            Box::pin(async move {
                if batch == 1 {
                    resume.notified().await;
                }
                Ok(true)
            })
        })
        .connect_lazy_with(maintenance_options);
    let mut host = Host::new(Duration::from_secs(5)).unwrap();
    let cleanup_store = Store::new(cleanup_pool.clone());
    let cadence = Duration::from_secs(3);
    let settings = MySqlResponseCleanup::new(cadence, 1).unwrap();
    host.service(
        "mysql-response-cleanup",
        RestartPolicy::NEVER,
        move |context| {
            let store = cleanup_store.clone();
            async move { mysql_response_cleanup(&store, settings, context).await }
        },
    )
    .unwrap();
    let handle = host.handle();
    assert!(!handle.snapshot().running);
    assert_eq!(counts(&pool).await, (3, 4));
    let running = tokio::spawn(host.run());
    assert_eq!(timeout(WAIT, committed.recv()).await.unwrap(), Some(1));
    assert_eq!(counts(&pool).await, (3, 3));
    next_page.notify_one();
    // Both the second page and the short terminator must occur within the
    // same wake, before a new configured interval could elapse.
    let next_batches = timeout(Duration::from_secs(2), async {
        (committed.recv().await, committed.recv().await)
    })
    .await
    .unwrap();
    assert_eq!(next_batches, (Some(2), Some(3)));
    assert_eq!(counts(&pool).await, (3, 2));
    assert!(handle.snapshot().ready);
    assert_eq!(counts(&control_pool).await, (1, 1));

    let next = created(
        order("/owned", "north", "answered", 4)
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_ne!(next, answered);
    created(
        order("/owned", "south", "unanswered", 4)
            .send()
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(
        created(order("/owned", "south", "fresh", 3).send().await.unwrap()).await,
        fresh
    );
    assert_eq!(
        created(
            order("/indefinite", "north", "keep", 3)
                .send()
                .await
                .unwrap()
        )
        .await,
        indefinite
    );
    assert_eq!(
        created(order("/other", "south", "control", 3).send().await.unwrap()).await,
        unscoped
    );
    assert_eq!(counts(&pool).await, (5, 4));
    println!(
        "one host wake committed two single-row pages across two tenants and a short terminator; independent pool saw the first commit before page two; fresh, indefinite and unenrolled-store replies survived"
    );

    handle.shutdown();
    timeout(WAIT, running).await.unwrap().unwrap().unwrap();
    assert!(!handle.snapshot().running);
    assert_eq!(handle.snapshot().services[0].state, ServiceState::Stopped);
    gate.release.notify_one();
    assert_eq!(
        pending.await.unwrap().unwrap().status(),
        StatusCode::BAD_REQUEST
    );
    stop_http.send(()).unwrap();
    timeout(WAIT, http).await.unwrap().unwrap();
    cleanup_pool.close().await;
    pool.close().await;
    control_pool.close().await;
    for database in [primary, control] {
        sqlx::query(&format!("DROP DATABASE `{database}`"))
            .execute(&admin)
            .await
            .unwrap();
    }
    admin.close().await;
    println!(
        "application requested shutdown; host and HTTP listener joined, pools closed and both databases dropped"
    );
}
