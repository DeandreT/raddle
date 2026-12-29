//! Synchronous PostgreSQL intent claims, without an acceptance job or replay body.
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::time::Duration;

use axum::http::{HeaderMap, HeaderName, StatusCode};
use chrono::{TimeDelta, Utc};
use raddle::RuntimeBuilder;
use raddle_axum::native::{
    ApiVersion, BodyMode, DeduplicationKey, DeduplicationPolicy, Endpoint, EndpointContext,
    EndpointContract, EndpointOutput, EndpointRegistration, EndpointResponse, HttpMethod,
    NativeApiBuilder, Parameter, ParameterSource, Problem, RequestInput, ResponseKind,
    VersionReader, Versioning,
};
use raddle_axum::{ApiError, Permission, Principal};
use raddle_postgres::Store;
use serde::Deserialize;
use serde_json::{Value, json};
use sqlx::PgPool;
use tokio::sync::Notify;

#[derive(Default)]
struct Counts {
    calls: AtomicUsize,
    entered: Notify,
    release: Notify,
}

struct Create<const N: usize>(Arc<Counts>);

#[derive(Deserialize)]
struct Order {
    item: String,
    reference: Option<String>,
}

impl<const N: usize> Endpoint for Create<N> {
    type Input = Order;
    type Resource = Value;
    type Error = Problem;

    async fn bind(&self, input: &mut RequestInput) -> Result<Order, Problem> {
        input.json().await?.ok_or_else(|| Problem::invalid("order"))
    }

    fn deduplication_key(&self, order: &Order) -> Result<Option<String>, Problem> {
        Ok(order.reference.clone())
    }

    async fn handle(
        &self,
        ctx: &mut EndpointContext,
        order: Order,
    ) -> Result<EndpointOutput<Value>, Problem> {
        self.0.calls.fetch_add(1, SeqCst);
        sqlx::query("INSERT INTO orders(item) VALUES ($1)")
            .bind(&order.item)
            .execute(ctx.scope()?.connection())
            .await
            .unwrap();
        match order.item.as_str() {
            "hold" => {
                self.0.entered.notify_one();
                self.0.release.notified().await;
            }
            "error" => return Err(Problem::new(StatusCode::BAD_GATEWAY)),
            "reject" => {
                return Ok(EndpointResponse::Status(StatusCode::UNPROCESSABLE_ENTITY).into());
            }
            "commit-rejected" => {
                sqlx::query("INSERT INTO commit_guard(id) VALUES (1), (1)")
                    .execute(ctx.scope()?.connection())
                    .await
                    .unwrap();
            }
            _ => {}
        }
        Ok(EndpointResponse::Created {
            resource: Some(json!({"item":order.item})),
            location: "/orders/1".into(),
        }
        .into())
    }

    fn map_error(&self, e: Problem) -> Problem {
        e
    }
}

fn prepare<const N: usize>(
    runtime: &mut RuntimeBuilder,
    path: &str,
    policy: DeduplicationPolicy,
    counts: &Arc<Counts>,
    versioning: Option<Versioning>,
) -> EndpointRegistration<Create<N>> {
    let mut c = EndpointContract::new(HttpMethod::Post, path, &format!("create{N}"));
    c.body = BodyMode::Json {
        optional: false,
        max_bytes: 4096,
    };
    c.responses = vec![ResponseKind::Created, ResponseKind::Status];
    if let DeduplicationKey::Route(key) = &policy.key {
        c.parameters
            .push(Parameter::typed::<String>(key, ParameterSource::Path, true));
    }
    c.deduplication = Some(policy);
    c.versioning = versioning;
    EndpointRegistration::prepare(runtime, c, Create::<N>(counts.clone())).unwrap()
}

fn auth(headers: &HeaderMap) -> Result<Principal, ApiError> {
    let (tenant, subject) = match headers.get("authorization").and_then(|v| v.to_str().ok()) {
        Some("Bearer buyer") => ("north", "buyer"),
        Some("Bearer other") => ("south", "buyer"),
        Some("Bearer colleague") => ("north", "colleague"),
        _ => return Err(ApiError::unauthorized()),
    };
    Principal::try_new(tenant, subject, [Permission::Invoke])
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn refusal_is_transactional_scoped_and_retained_until_cleanup(pool: PgPool) {
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    store.enable_logical_deduplication().await.unwrap();
    sqlx::raw_sql(
        "CREATE TABLE orders(item text NOT NULL);
         CREATE TABLE commit_guard(id integer UNIQUE DEFERRABLE INITIALLY DEFERRED)",
    )
    .execute(&pool)
    .await
    .unwrap();
    let counts = Arc::new(Counts::default());
    let mut rt = RuntimeBuilder::default();
    let mut policy = DeduplicationPolicy::new(store.clone());
    policy.duplicate_status = Some(StatusCode::CONFLICT);
    policy.window_seconds = 1;
    let orders = prepare::<0>(&mut rt, "/orders", policy.clone(), &counts, None);
    let other = prepare::<1>(&mut rt, "/other", policy, &counts, None);
    let mut optional = DeduplicationPolicy::new(store.clone());
    optional.key = DeduplicationKey::Header(HeaderName::from_static("x-intent"));
    optional.required = false;
    let opt = prepare::<2>(&mut rt, "/opt", optional.clone(), &counts, None);
    optional.required = true;
    optional.key = DeduplicationKey::Input;
    let body = prepare::<3>(&mut rt, "/body", optional.clone(), &counts, None);
    optional.key = DeduplicationKey::Route("reference".into());
    let route = prepare::<4>(&mut rt, "/route/{reference}", optional, &counts, None);
    let versioned = prepare::<5>(
        &mut rt,
        "/versioned",
        DeduplicationPolicy::new(store.clone()),
        &counts,
        Some(Versioning {
            supported: vec![ApiVersion::new("1"), ApiVersion::new("2")],
            mapped: vec![],
            readers: vec![VersionReader::Header("x-api-version".into())],
            default: None,
            neutral: false,
        }),
    );
    let mut builder = NativeApiBuilder::new(rt.build(), auth);
    builder
        .default_duplicate_status(StatusCode::NO_CONTENT)
        .unwrap();
    builder.endpoint(orders).unwrap();
    builder.endpoint(other).unwrap();
    builder.endpoint(opt).unwrap();
    builder.endpoint(body).unwrap();
    builder.endpoint(route).unwrap();
    builder.endpoint(versioned).unwrap();
    let api = builder.build();
    let paths = &api.specification()["paths"];
    assert_eq!(paths["/orders"]["post"]["parameters"][0]["required"], true);
    assert_eq!(
        paths["/orders"]["post"]["responses"]["409"]["x-duplicate-request"],
        true
    );
    assert_eq!(
        paths["/opt"]["post"]["responses"]["204"]["x-duplicate-request"],
        true
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, api.router()).await.unwrap() });
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .build()
        .unwrap();
    let post = |path: &str, who: &str, item: &str| {
        client
            .post(format!("http://{addr}/{path}"))
            .bearer_auth(who)
            .json(&json!({"item":item,"reference":"same"}))
    };
    let keyed =
        |item: &str, key: &str| post("orders", "buyer", item).header("Idempotency-Key", key);
    let missing = post("orders", "buyer", "missing").send().await.unwrap();
    assert_eq!(missing.status(), 400);
    assert_eq!(missing.json::<Value>().await.unwrap()["status"], 400);
    let before = Utc::now();
    let first = tokio::spawn(keyed("hold", "same").send());
    tokio::time::timeout(Duration::from_secs(5), counts.entered.notified())
        .await
        .unwrap();
    let entered = Utc::now();
    let repeat = tokio::spawn(keyed("changed", "same").send());
    // Observe the actual second insert waiting on the first, not a scheduling delay.
    tokio::time::timeout(Duration::from_secs(5), async {
        while !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT FROM pg_stat_activity WHERE datname=current_database()
             AND query LIKE 'INSERT INTO raddle_logical_deduplication_hashed%'
             AND cardinality(pg_blocking_pids(pid)) > 0)",
        )
        .fetch_one(&pool)
        .await
        .unwrap()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(counts.calls.load(SeqCst), 1);
    counts.release.notify_one();
    let created = first.await.unwrap().unwrap();
    assert_eq!(created.status(), 201);
    assert_eq!(created.headers()["location"], "/orders/1");
    assert_eq!(created.json::<Value>().await.unwrap()["item"], "hold");
    let duplicate = repeat.await.unwrap().unwrap();
    assert_eq!(duplicate.status(), 409);
    assert_eq!(
        duplicate.headers()["content-type"],
        "application/problem+json"
    );
    assert_eq!(duplicate.json::<Value>().await.unwrap()["status"], 409);
    assert_eq!(keyed("hold", "same").send().await.unwrap().status(), 409);
    let expiry: chrono::DateTime<Utc> =
        sqlx::query_scalar("SELECT expires_at FROM raddle_logical_deduplication_hashed")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(expiry >= before + TimeDelta::seconds(1) - TimeDelta::microseconds(1));
    assert!(expiry <= entered + TimeDelta::seconds(1));
    assert_eq!(
        store
            .delete_expired_logical_claims(expiry - TimeDelta::microseconds(1), 10)
            .await
            .unwrap(),
        0
    );
    while Utc::now() <= expiry {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(keyed("changed", "same").send().await.unwrap().status(), 409);
    assert_eq!(counts.calls.load(SeqCst), 1);
    assert_eq!(
        store
            .delete_expired_logical_claims(expiry, 10)
            .await
            .unwrap(),
        1
    );
    assert_eq!(keyed("new", "same").send().await.unwrap().status(), 201);
    for (path, who) in [
        ("orders", "other"),
        ("other", "buyer"),
        ("orders", "colleague"),
    ] {
        assert_eq!(
            post(path, who, "independent")
                .header("Idempotency-Key", "same")
                .send()
                .await
                .unwrap()
                .status(),
            201
        );
    }
    for (version, subject, status) in [
        ("1", "buyer", 201),
        ("2", "buyer", 201),
        ("1", "colleague", 201),
        ("1", "buyer", 204),
        ("2", "buyer", 204),
        ("1", "colleague", 204),
    ] {
        assert_eq!(
            post("versioned", subject, "versioned")
                .header("x-api-version", version)
                .header("Idempotency-Key", "same")
                .send()
                .await
                .unwrap()
                .status(),
            status
        );
    }
    // Both writes succeed in the handler; PostgreSQL rejects the deferred
    // uniqueness violation only at commit. The same key must then be reusable.
    for (item, code) in [("error", 502), ("reject", 422), ("commit-rejected", 503)] {
        assert_eq!(keyed(item, item).send().await.unwrap().status(), code);
        assert_eq!(keyed("fixed", item).send().await.unwrap().status(), 201);
    }
    for _ in 0..2 {
        assert_eq!(
            post("opt", "buyer", "free").send().await.unwrap().status(),
            201
        );
    }
    for path in ["opt", "body", "route/same"] {
        for (item, status) in [("once", 201), ("never", 204)] {
            let mut req = post(path, "buyer", item).header("Idempotency-Key", item);
            if path == "opt" {
                req = req.header("x-intent", "same");
            }
            let response = req.send().await.unwrap();
            assert_eq!(response.status(), status);
            if status == 204 {
                assert!(response.bytes().await.unwrap().is_empty());
            }
        }
    }
    for path in ["body", "route/another"] {
        let response = client
            .post(format!("http://{addr}/{path}"))
            .bearer_auth("buyer")
            .json(&json!({"item":"another","reference": if path=="body" {"new"} else {"same"}}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 201);
    }
    let actual: String =
        sqlx::query_scalar("SELECT string_agg(item, ',' ORDER BY item) FROM orders")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        actual,
        "another,another,fixed,fixed,fixed,free,free,hold,independent,independent,independent,new,once,once,once,versioned,versioned,versioned"
    );
    assert_eq!(counts.calls.load(SeqCst), 21);
    let guard_rows: i64 = sqlx::query_scalar("SELECT count(*) FROM commit_guard")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(guard_rows, 0);
    server.abort();
    let _ = server.await;
}
