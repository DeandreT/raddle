//! Tag eviction across outstanding reads and committed PostgreSQL writes.
#![allow(clippy::unwrap_used)]

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::time::Duration;

use axum::body::{Body, to_bytes};
use axum::http::{HeaderMap, Request};
use raddle::RuntimeBuilder;
use raddle_axum::native::{
    BodyMode, CacheEligibility, DeduplicationPolicy, Endpoint, EndpointContext, EndpointContract,
    EndpointOutput, EndpointRegistration, EndpointResponse, HttpMethod, NativeApiBuilder,
    OutputCache, OutputCachePolicy, Problem, RequestInput,
};
use raddle_axum::{ApiError, Permission, Principal};
use raddle_postgres::Store;
use sqlx::PgPool;
use tokio::sync::Notify;
use tower::ServiceExt;

struct Read<F>(F);

impl<F, Fut> Endpoint for Read<F>
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = i32> + Send,
{
    type Input = ();
    type Resource = i32;
    type Error = Infallible;

    async fn bind(&self, _: &mut RequestInput) -> Result<(), Problem> {
        Ok(())
    }

    async fn handle(
        &self,
        _: &mut EndpointContext,
        (): (),
    ) -> Result<EndpointOutput<i32>, Infallible> {
        Ok(EndpointResponse::Json((self.0)().await).into())
    }
}

struct Write(OutputCache);

impl Endpoint for Write {
    type Input = i32;
    type Resource = i32;
    type Error = Problem;

    async fn bind(&self, input: &mut RequestInput) -> Result<i32, Problem> {
        input.json().await?.ok_or_else(|| Problem::invalid("value"))
    }

    async fn handle(
        &self,
        context: &mut EndpointContext,
        value: i32,
    ) -> Result<EndpointOutput<i32>, Problem> {
        sqlx::query("UPDATE prices SET value = $1 WHERE id = 1")
            .bind(value)
            .execute(context.scope()?.connection())
            .await
            .unwrap();
        Ok(EndpointResponse::Json(value).into())
    }

    async fn after_commit(&self, _: &mut EndpointContext) -> Result<(), Problem> {
        self.0.evict_tag("prices")?;
        Ok(())
    }
}

fn app<F, Fut>(cache: OutputCache, read: F, store: Option<Store>) -> axum::Router
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = i32> + Send + 'static,
{
    let mut runtime = RuntimeBuilder::default();
    let mut get = EndpointContract::new(HttpMethod::Get, "/price", "price");
    get.output_cache = Some(OutputCachePolicy {
        store: cache.clone(),
        ttl: Duration::from_secs(300),
        vary_query: vec![],
        vary_headers: vec![],
        tags: vec!["prices".into()],
        eligibility: CacheEligibility::AuthenticatedPartition,
    });
    let reader = EndpointRegistration::prepare(&mut runtime, get, Read(read)).unwrap();
    let writer = store.map(|store| {
        let mut put = EndpointContract::new(HttpMethod::Put, "/price", "changePrice");
        put.body = BodyMode::Json {
            optional: false,
            max_bytes: 64,
        };
        put.deduplication = Some(DeduplicationPolicy::new(store));
        EndpointRegistration::prepare(&mut runtime, put, Write(cache)).unwrap()
    });
    let mut api = NativeApiBuilder::new(
        runtime.build(),
        |_: &HeaderMap| -> Result<Principal, ApiError> {
            Principal::try_new("tenant", "buyer", [Permission::Invoke])
        },
    );
    api.endpoint(reader).unwrap();
    if let Some(writer) = writer {
        api.endpoint(writer).unwrap();
    }
    api.build().router()
}

async fn price(app: &axum::Router) -> i32 {
    let response = app
        .clone()
        .oneshot(Request::get("/price").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    serde_json::from_slice(&to_bytes(response.into_body(), 64).await.unwrap()).unwrap()
}

#[tokio::test]
async fn evicted_in_flight_fill_cannot_replace_a_newer_price() {
    let cache = OutputCache::new(1, 128).unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let router = app(
        cache.clone(),
        {
            let calls = calls.clone();
            let entered = entered.clone();
            let release = release.clone();
            move || {
                let entered = entered.clone();
                let release = release.clone();
                let first = calls.fetch_add(1, SeqCst) == 0;
                async move {
                    if first {
                        entered.notify_one();
                        release.notified().await;
                        10
                    } else {
                        20
                    }
                }
            }
        },
        None,
    );
    let old = price(&router);
    tokio::pin!(old);
    tokio::select! {
        _ = entered.notified() => {}
        value = &mut old => panic!("unexpected early price: {value}"),
    }
    assert_eq!(cache.evict_tag("prices").unwrap(), 1);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), price(&router))
            .await
            .unwrap(),
        20
    );
    release.notify_one();
    assert_eq!(old.await, 10);
    assert_eq!(price(&router).await, 20);
    assert_eq!(calls.load(SeqCst), 2);
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn only_a_committed_price_change_invalidates_cached_reads(pool: PgPool) {
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    store.enable_logical_deduplication().await.unwrap();
    // Both UPDATEs succeed. The deferred constraint rejects 99 only at COMMIT.
    sqlx::raw_sql(
        "CREATE TABLE prices(id int PRIMARY KEY, value int UNIQUE DEFERRABLE INITIALLY DEFERRED);
                   INSERT INTO prices VALUES (1, 10), (2, 99)",
    )
    .execute(&pool)
    .await
    .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let router = app(
        OutputCache::new(1, 128).unwrap(),
        {
            let calls = calls.clone();
            move || {
                calls.fetch_add(1, SeqCst);
                let pool = pool.clone();
                async move {
                    sqlx::query_scalar("SELECT value FROM prices WHERE id = 1")
                        .fetch_one(&pool)
                        .await
                        .unwrap()
                }
            }
        },
        Some(store),
    );
    let change = |value: i32| {
        router.clone().oneshot(
            Request::put("/price")
                .header("content-type", "application/json")
                .header("idempotency-key", "price-change")
                .body(Body::from(value.to_string()))
                .unwrap(),
        )
    };
    assert_eq!(price(&router).await, 10);
    assert_eq!(change(99).await.unwrap().status(), 503);
    assert_eq!(price(&router).await, 10);
    assert_eq!(calls.load(SeqCst), 1);
    assert_eq!(change(20).await.unwrap().status(), 200);
    assert_eq!(price(&router).await, 20);
    assert_eq!(change(20).await.unwrap().status(), 409);
    assert_eq!(price(&router).await, 20);
    assert_eq!(calls.load(SeqCst), 2);
}
