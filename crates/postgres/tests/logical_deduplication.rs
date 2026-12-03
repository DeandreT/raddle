//! Logical claims through registered workers on independent PostgreSQL sessions.
#![allow(clippy::unwrap_used)]

use std::{sync::Arc, time::Duration};

use chrono::{DateTime, Utc};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_postgres::{
    Delivery, DeliveryKind, HandlerFailure, JobStatus, RetryPolicy, Store, Worker,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::{sync::Notify, time};
use uuid::Uuid;

const KEY: &str = "invoice-José";
const ROUTE: &str = "record-payment";
const SECOND_WORKER: &str = "raddle-logical-second-worker";
const WAIT: Duration = Duration::from_secs(20);

#[derive(Deserialize, Serialize)]
struct Payment(String);

impl WireMessage for Payment {
    const NAME: &'static str = "test.logical-payment";
    const VERSION: u32 = 1;
}

async fn stage(store: &Store, tenant: &str, label: &str, key: Option<&str>) -> (Uuid, Uuid) {
    let mut envelope = Envelope::encode(&Payment(label.into())).unwrap();
    if let Some(key) = key {
        envelope = envelope
            .with_header("deduplication-id".into(), key.into())
            .unwrap();
    }
    let mut scope = store.begin().await.unwrap();
    let now = Utc::now();
    let jobs = scope
        .stage(
            "test",
            tenant,
            &envelope,
            &[Delivery::new(DeliveryKind::Local, ROUTE, now)],
        )
        .await
        .unwrap();
    scope.commit(now).await.unwrap();
    (jobs[0], envelope.id())
}

#[derive(Default)]
struct Gate {
    entered: Notify,
    release: Notify,
}

fn worker(store: &Store, window: Duration, gate: Option<Arc<Gate>>) -> Worker {
    let mut worker = Worker::new(
        store.clone(),
        RetryPolicy::try_new(Duration::from_secs(1), Duration::from_secs(10), WAIT * 3).unwrap(),
    );
    worker
        .handle_deduplicated::<Payment, _>(
            ROUTE,
            Codecs::default(),
            window,
            move |payment, scope| {
                let gate = gate.clone();
                Box::pin(async move {
                    let envelope = scope.envelope().unwrap().unwrap();
                    let tenant = scope.tenant().unwrap().to_owned();
                    sqlx::query("INSERT INTO effects VALUES ($1,$2,$3)")
                        .bind(&payment.0)
                        .bind(envelope.id())
                        .bind(tenant)
                        .execute(scope.connection())
                        .await
                        .unwrap();
                    if let Some(gate) = gate {
                        gate.entered.notify_one();
                        gate.release.notified().await;
                    }
                    if payment.0 == "reject" {
                        return Err(HandlerFailure::Reject);
                    }
                    Ok(())
                })
            },
        )
        .unwrap();
    worker
}

async fn waits_for_logical_claim(pool: &PgPool) {
    time::timeout(WAIT, async {
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS (
                     SELECT 1 FROM pg_stat_activity
                     WHERE application_name = $1 AND datname = current_database()
                       AND query LIKE 'INSERT INTO raddle_logical_deduplication_hashed%'
                       AND cardinality(pg_blocking_pids(pid)) > 0
                 )",
            )
            .bind(SECOND_WORKER)
            .fetch_one(pool)
            .await
            .unwrap();
            if waiting {
                break;
            }
            time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn logical_claims_follow_the_registered_handlers_transaction(pool: PgPool) {
    let store = Store::new(pool.clone());
    let second_pool = PgPoolOptions::new()
        .connect_with(
            pool.connect_options()
                .as_ref()
                .clone()
                .application_name(SECOND_WORKER),
        )
        .await
        .unwrap();
    let second_store = Store::new(second_pool.clone());
    let mut ordinary = Worker::new(store.clone(), RetryPolicy::default());
    ordinary
        .handle::<Payment, _>(ROUTE, Codecs::default(), |_, _| Box::pin(async { Ok(()) }))
        .unwrap();
    let (ordinary_job, _) = stage(&store, "a", "ordinary", Some(KEY)).await;
    assert_eq!(ordinary.run_once(1).await.unwrap(), 1);
    let absent: bool =
        sqlx::query_scalar("SELECT to_regclass('raddle_logical_deduplication_hashed') IS NULL")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(absent);
    let old_job = || {
        sqlx::query_scalar::<_, serde_json::Value>(
            "SELECT to_jsonb(j) FROM raddle_jobs j WHERE id=$1",
        )
        .bind(ordinary_job)
        .fetch_one(&pool)
    };
    let before_enrollment = old_job().await.unwrap();

    store.enable_logical_deduplication().await.unwrap();
    // Ordinary migrations still validate their original checksums after enrollment.
    store.migrate().await.unwrap();
    sqlx::query("CREATE TABLE effects (label text PRIMARY KEY, envelope_id uuid, tenant text)")
        .execute(&pool)
        .await
        .unwrap();

    let gate = Arc::new(Gate::default());
    let first = worker(&store, Duration::from_secs(1), Some(Arc::clone(&gate)));
    let second = worker(&second_store, Duration::from_secs(3600), None);
    let (winner_job, winner_id) = stage(&store, "a", "winner", Some(KEY)).await;
    let (repeat_job, repeat_id) = stage(&second_store, "b", "repeat", Some(KEY)).await;
    assert_ne!(winner_id, repeat_id);
    let (first_result, second_result, ()) = tokio::join!(
        first.run_once(1),
        async {
            time::timeout(WAIT, gate.entered.notified()).await.unwrap();
            second.run_once(1).await
        },
        async {
            waits_for_logical_claim(&pool).await;
            let effects: i64 = sqlx::query_scalar("SELECT count(*) FROM effects")
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(effects, 0, "the winner has not committed its effect");
            gate.release.notify_one();
        }
    );
    assert_eq!(first_result.unwrap(), 1);
    assert_eq!(second_result.unwrap(), 1);

    let (accent_job, accent_id) = stage(&store, "a", "accent", Some("invoice-Jose")).await;
    let (case_job, case_id) = stage(&store, "a", "case", Some("invoice-josé")).await;
    assert_eq!(second.run_once(2).await.unwrap(), 2);
    let (rejected_job, _) = stage(&store, "a", "reject", Some("retry-key")).await;
    assert_eq!(second.run_once(1).await.unwrap(), 1);
    assert_eq!(
        store
            .inspect("a", rejected_job)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Dead
    );
    let retained: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM raddle_logical_deduplication_hashed WHERE logical_id=$1)",
    )
    .bind("retry-key")
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(!retained);
    let (recovered_job, recovered_id) = stage(&store, "a", "recovered", Some("retry-key")).await;
    assert_eq!(second.run_once(1).await.unwrap(), 1);
    let (missing_job, _) = stage(&store, "a", "missing", None).await;
    assert_eq!(second.run_once(1).await.unwrap(), 1);
    assert_eq!(
        store
            .inspect("a", missing_job)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Dead
    );

    for (tenant, job) in [
        ("a", ordinary_job),
        ("a", winner_job),
        ("b", repeat_job),
        ("a", accent_job),
        ("a", case_job),
        ("a", recovered_job),
    ] {
        let job = store.inspect(tenant, job).await.unwrap().unwrap();
        assert_eq!((job.status, job.attempts), (JobStatus::Completed, 1));
    }
    let rows: Vec<(String, Uuid, String)> =
        sqlx::query_as("SELECT label,envelope_id,tenant FROM effects ORDER BY label")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        rows,
        [
            ("accent".into(), accent_id, "a".into()),
            ("case".into(), case_id, "a".into()),
            ("recovered".into(), recovered_id, "a".into()),
            ("winner".into(), winner_id, "a".into()),
        ]
    );
    let (id, expires): (String, DateTime<Utc>) = sqlx::query_as(
        "SELECT logical_id,expires_at FROM raddle_logical_deduplication_hashed WHERE id_hash=$1",
    )
    .bind(&Sha256::digest(KEY.as_bytes())[..])
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(id, KEY);
    assert_eq!(
        store
            .delete_expired_logical_claims(expires, 1)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        store
            .delete_expired_logical_claims(expires, 1)
            .await
            .unwrap(),
        0
    );
    let (after_cleanup, _) = stage(&store, "a", "after-cleanup", Some(KEY)).await;
    assert_eq!(second.run_once(1).await.unwrap(), 1);
    assert_eq!(
        store
            .inspect("a", after_cleanup)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Completed
    );
    assert!(
        sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT 1 FROM effects WHERE label='after-cleanup')"
        )
        .fetch_one(&pool)
        .await
        .unwrap()
    );
    assert_eq!(old_job().await.unwrap(), before_enrollment);
    second_pool.close().await;
    eprintln!(
        "separate PostgreSQL sessions contended on one claim; both jobs completed with one committed effect; case/accent controls, reject rollback, and explicit cleanup passed"
    );
}
