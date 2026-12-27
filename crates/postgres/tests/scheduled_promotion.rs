//! Native equivalent of the V6.62.0 scheduled promotion contracts.
#![allow(clippy::unwrap_used)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_postgres::{
    Delivery, DeliveryKind, Error, HandlerFailure, JobStatus, RetryPolicy, ScheduledMessageQuery,
    Store, Worker,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use uuid::Uuid;

const SOURCE: &str = "scheduled-integration";
const LEASE: Duration = Duration::from_secs(30);

#[derive(Serialize, Deserialize)]
struct Message(u32);

impl WireMessage for Message {
    const NAME: &'static str = "test.scheduled-promotion";
    const VERSION: u32 = 1;
}

fn envelope() -> Envelope {
    Envelope::encode(&Message(42))
        .unwrap()
        .correlated(Uuid::new_v4(), Uuid::new_v4())
        .unwrap()
        .with_header("saga-id".into(), "order-42".into())
        .unwrap()
        .with_header("tenant".into(), "not-authoritative".into())
        .unwrap()
}

fn local(destination: &str, due: DateTime<Utc>) -> Delivery {
    Delivery::new(DeliveryKind::Local, destination, due)
}

async fn book(store: &Store, tenant: &str, wire: &Envelope, deliveries: &[Delivery]) -> Vec<Uuid> {
    let mut scope = store.begin().await.unwrap();
    let ids = scope
        .stage_scheduled(SOURCE, tenant, wire, deliveries)
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    ids
}

async fn row(pool: &PgPool, id: Uuid) -> Value {
    sqlx::query_scalar("SELECT to_jsonb(j) FROM raddle_jobs j WHERE id=$1")
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap()
}

fn custody(mut record: Value) -> Value {
    let record_object = record.as_object_mut().unwrap();
    for field in [
        "status",
        "owner",
        "lease_until",
        "generation",
        "attempts",
        "available_at",
        "completed_at",
        "last_error",
    ] {
        record_object.remove(field);
    }
    record
}

async fn wait_until(due: DateTime<Utc>) {
    // Observe the real time gate without changing any persisted due timestamp.
    let wait = (due - Utc::now()).to_std().unwrap_or_default();
    tokio::time::sleep(wait + Duration::from_millis(10)).await;
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn first_due_claim_preserves_origin_and_leaves_same_id_siblings_untouched(pool: PgPool) {
    let store = Store::new(pool.clone());
    sqlx::query("CREATE SCHEMA alternate_store")
        .execute(&pool)
        .await
        .unwrap();
    let other_pool = PgPoolOptions::new()
        .after_connect(|connection, _| {
            Box::pin(async move {
                sqlx::query("SET search_path TO alternate_store")
                    .execute(connection)
                    .await?;
                Ok(())
            })
        })
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let alternate = Store::new(other_pool.clone());
    alternate.migrate().await.unwrap();
    let wire = envelope();
    let foreign = book(
        &alternate,
        "shop",
        &wire,
        &[local("due", Utc::now() + TimeDelta::minutes(10))],
    )
    .await[0];
    let foreign_before = row(&other_pool, foreign).await;
    let origin_schema: String = sqlx::query_scalar("SELECT current_schema()")
        .fetch_one(&pool)
        .await
        .unwrap();

    let mut scope = store.begin().await.unwrap();
    let ordinary = scope
        .stage(SOURCE, "shop", &wire, &[local("ordinary", Utc::now())])
        .await
        .unwrap()[0];
    scope.commit(Utc::now()).await.unwrap();
    let ordinary_claim = store
        .claim_for(DeliveryKind::Local, "ordinary", 1, LEASE, Utc::now())
        .await
        .unwrap()
        .pop()
        .unwrap();
    let ordinary_before = row(&pool, ordinary).await;
    assert_eq!(ordinary_before["status"], "active");
    assert!(ordinary_before["owner"].is_string());

    let due = DateTime::from_timestamp(Utc::now().timestamp() + 5, 0).unwrap();
    let booked = book(
        &store,
        "shop",
        &wire,
        &[
            local("due", due),
            local("later", due + TimeDelta::minutes(10)),
        ],
    )
    .await;
    let first = booked[0];
    let sibling = booked[1];
    let before = row(&pool, first).await;
    let sibling_before = row(&pool, sibling).await;
    assert_eq!(before["status"], "ready");
    assert_eq!(before["scheduled_contract"], Message::NAME);
    assert!(before["owner"].is_null() && before["lease_until"].is_null());
    assert!(
        store
            .claim(DeliveryKind::Local, 10, LEASE, Utc::now())
            .await
            .unwrap()
            .is_empty()
    );
    wait_until(due).await;

    // Time alone does not promote or own the row. The claim does both.
    assert_eq!(row(&pool, first).await, before);
    assert_eq!(
        store
            .scheduled_messages("shop", &ScheduledMessageQuery::default())
            .await
            .unwrap()
            .total_count,
        2
    );
    let claims = store
        .claim(DeliveryKind::Local, 10, LEASE, Utc::now())
        .await
        .unwrap();
    assert_eq!(claims.len(), 1);
    let claim = &claims[0];
    assert_eq!(
        (
            claim.id(),
            claim.tenant(),
            claim.source(),
            claim.destination()
        ),
        (first, "shop", SOURCE, "due")
    );
    assert_eq!(
        claim.envelope().unwrap().to_vec().unwrap(),
        wire.to_vec().unwrap()
    );
    let active = row(&pool, first).await;
    assert_eq!(active["status"], "active");
    assert_eq!(active["attempts"], 1);
    assert_eq!(active["generation"], 1);
    assert!(active["owner"].is_string() && active["lease_until"].is_string());
    assert_eq!(active["available_at"], before["available_at"]);
    assert_eq!(custody(active), custody(before));
    let remaining = store
        .scheduled_messages("shop", &ScheduledMessageQuery::default())
        .await
        .unwrap();
    assert_eq!(remaining.total_count, 1);
    assert_eq!(remaining.items[0].id, sibling);
    assert!(matches!(
        alternate.execution(claim, Utc::now()).await,
        Err(Error::StaleClaim)
    ));
    let mut execution = store.execution(claim, Utc::now()).await.unwrap();
    let active_schema: String = sqlx::query_scalar("SELECT current_schema()")
        .fetch_one(execution.connection())
        .await
        .unwrap();
    assert_eq!(active_schema, origin_schema);
    assert_eq!(
        execution.envelope().unwrap().unwrap().to_vec().unwrap(),
        wire.to_vec().unwrap()
    );
    execution.commit(Utc::now()).await.unwrap();
    assert_eq!(
        store.inspect("shop", first).await.unwrap().unwrap().status,
        JobStatus::Completed
    );
    assert_eq!(row(&pool, ordinary).await, ordinary_before);
    assert_eq!(row(&pool, sibling).await, sibling_before);
    assert_eq!(row(&other_pool, foreign).await, foreign_before);
    store
        .execution(&ordinary_claim, Utc::now())
        .await
        .unwrap()
        .rollback()
        .await
        .unwrap();
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn promoted_bookings_run_and_retry_in_the_normal_worker(pool: PgPool) {
    let store = Store::new(pool.clone());
    sqlx::query("CREATE TABLE applied_promotion(tenant text PRIMARY KEY, job_id uuid NOT NULL, attempt integer NOT NULL)")
        .execute(&pool).await.unwrap();
    let wire = envelope();
    let due = DateTime::from_timestamp(Utc::now().timestamp() + 5, 0).unwrap();
    let shop = book(&store, "shop", &wire, &[local("work", due)]).await[0];
    let neighbor = book(&store, "neighbor", &wire, &[local("work", due)]).await[0];
    let before = row(&pool, shop).await;
    let neighbor_before = row(&pool, neighbor).await;
    let wire_bytes = wire.to_vec().unwrap();
    let observations = Arc::new(Mutex::new(Vec::new()));
    let received = observations.clone();
    let retry_delay = Duration::from_secs(1);
    let policy = RetryPolicy::try_new(retry_delay, retry_delay, Duration::from_secs(5)).unwrap();
    let mut worker = Worker::new(store.clone(), policy);
    worker
        .handle::<Message, _>("work", Codecs::default(), move |message, scope| {
            let observations = received.clone();
            let expected = wire_bytes.clone();
            Box::pin(async move {
                assert_eq!(message.0, 42);
                let tenant = scope.tenant().unwrap().to_owned();
                let id = match tenant.as_str() {
                    "shop" => shop,
                    "neighbor" => neighbor,
                    _ => panic!("unexpected custody tenant: {tenant}"),
                };
                assert_eq!(
                    scope.envelope().unwrap().unwrap().to_vec().unwrap(),
                    expected
                );
                let (source, route, attempt): (String, String, i32) = sqlx::query_as(
                    "SELECT source,destination,attempts FROM raddle_jobs
                 WHERE id=$1 AND tenant=$2 AND status='active' AND owner IS NOT NULL",
                )
                .bind(id)
                .bind(&tenant)
                .fetch_one(scope.connection())
                .await
                .unwrap();
                assert_eq!((source.as_str(), route.as_str()), (SOURCE, "work"));
                observations
                    .lock()
                    .unwrap()
                    .push((tenant.clone(), id, attempt));
                sqlx::query("INSERT INTO applied_promotion VALUES($1,$2,$3)")
                    .bind(&tenant)
                    .bind(id)
                    .bind(attempt)
                    .execute(scope.connection())
                    .await
                    .unwrap();
                if tenant == "shop" && attempt == 1 {
                    Err(HandlerFailure::Retry)
                } else {
                    Ok(())
                }
            })
        })
        .unwrap();
    assert_eq!(worker.run_once(10).await.unwrap(), 0);
    wait_until(due).await;
    assert_eq!(worker.run_once(10).await.unwrap(), 2);
    let retry = store.inspect("shop", shop).await.unwrap().unwrap();
    assert_eq!(
        (retry.status, retry.attempts, retry.last_error.as_deref()),
        (JobStatus::Ready, 1, Some("retry"))
    );
    assert_eq!(
        store
            .inspect("neighbor", neighbor)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Completed
    );
    assert_eq!(
        store
            .scheduled_messages("shop", &ScheduledMessageQuery::default())
            .await
            .unwrap()
            .total_count,
        0
    );
    let committed: Vec<String> = sqlx::query_scalar("SELECT tenant FROM applied_promotion")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(committed, ["neighbor"]);

    let retry_at: DateTime<Utc> =
        sqlx::query_scalar("SELECT available_at FROM raddle_jobs WHERE id=$1")
            .bind(shop)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(retry_at > due);
    wait_until(retry_at).await;
    assert_eq!(worker.run_once(10).await.unwrap(), 1);
    assert_eq!(worker.run_once(10).await.unwrap(), 0);
    let mut dispatched = observations.lock().unwrap().clone();
    dispatched.sort();
    assert_eq!(
        dispatched,
        [
            ("neighbor".into(), neighbor, 1),
            ("shop".into(), shop, 1),
            ("shop".into(), shop, 2)
        ]
    );
    let committed: Vec<(String, Uuid, i32)> =
        sqlx::query_as("SELECT tenant,job_id,attempt FROM applied_promotion ORDER BY tenant")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        committed,
        [("neighbor".into(), neighbor, 1), ("shop".into(), shop, 2)]
    );
    let finished = store.inspect("shop", shop).await.unwrap().unwrap();
    assert_eq!(
        (finished.status, finished.attempts, finished.message_id),
        (JobStatus::Completed, 2, wire.id())
    );
    assert_eq!(custody(row(&pool, shop).await), custody(before));
    assert_eq!(
        custody(row(&pool, neighbor).await),
        custody(neighbor_before)
    );
}
