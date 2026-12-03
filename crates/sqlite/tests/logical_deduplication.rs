//! Opt-in handler-level logical identity in a reopened SQLite database file.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::{DateTime, Utc};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_sqlite::{Delivery, DeliveryKind, FailureDisposition, Store, Worker};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

const ROUTE: &str = "record-payment";
const KEY: &str = "invoice-José";

#[derive(Deserialize, Serialize)]
struct Payment(String);

impl WireMessage for Payment {
    const NAME: &'static str = "test.logical-payment";
    const VERSION: u32 = 1;
}

fn worker(store: &Store, window: Duration) -> Worker {
    let mut worker = Worker::try_new(store.clone(), Duration::from_secs(20)).unwrap();
    worker
        .handle_deduplicated::<Payment, _>(ROUTE, Codecs::default(), window, |payment, scope| {
            Box::pin(async move {
                let tenant = scope.tenant().unwrap().to_owned();
                let envelope_id = scope.envelope().unwrap().unwrap().id().to_string();
                sqlx::query("INSERT INTO payment_effects VALUES (?, ?, ?)")
                    .bind(tenant)
                    .bind(envelope_id)
                    .bind(&payment.0)
                    .execute(scope.connection())
                    .await
                    .unwrap();
                if payment.0 == "reject-after-write" {
                    return Err(FailureDisposition::Reject);
                }
                Ok(())
            })
        })
        .unwrap();
    worker
}

async fn send(
    store: &Store,
    worker: &Worker,
    tenant: &str,
    key: Option<&str>,
    data: &str,
    status: &str,
) -> Uuid {
    let mut envelope = Envelope::encode(&Payment(data.into())).unwrap();
    if let Some(key) = key {
        envelope = envelope
            .with_header("deduplication-id".into(), key.into())
            .unwrap();
    }
    let mut scope = store.begin().await.unwrap();
    let now = Utc::now();
    let jobs = scope
        .stage(
            "fixture",
            tenant,
            &envelope,
            &[Delivery::new(DeliveryKind::Local, ROUTE, now)],
        )
        .await
        .unwrap();
    scope.commit(now).await.unwrap();
    let job = jobs[0];
    assert_eq!(
        store.inspect(tenant, job).await.unwrap().unwrap().status,
        "ready"
    );
    assert!(worker.run_once().await.unwrap());
    assert_eq!(
        store.inspect(tenant, job).await.unwrap().unwrap().status,
        status
    );
    envelope.id()
}

async fn effects(store: &Store) -> Vec<(String, String, String)> {
    let mut scope = store.begin().await.unwrap();
    let rows =
        sqlx::query_as("SELECT tenant, envelope_id, payment FROM payment_effects ORDER BY rowid")
            .fetch_all(scope.connection())
            .await
            .unwrap();
    scope.rollback().await.unwrap();
    rows
}

#[tokio::test]
async fn registered_handler_refuses_retained_logical_id_after_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("logical.sqlite");
    let store = Store::open(&path).await.unwrap();
    store.migrate().await.unwrap();
    let mut setup = store.begin().await.unwrap();
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM sqlite_schema WHERE name='raddle_logical_deduplication_hashed'",
    )
    .fetch_one(setup.connection())
    .await
    .unwrap();
    assert_eq!(count, 0);
    sqlx::query("CREATE TABLE payment_effects (tenant TEXT, envelope_id TEXT, payment TEXT)")
        .execute(setup.connection())
        .await
        .unwrap();
    setup.commit(Utc::now()).await.unwrap();
    store.enable_logical_deduplication().await.unwrap();
    let first = send(
        &store,
        &worker(&store, Duration::from_micros(1)),
        "tenant-a",
        Some(KEY),
        "first",
        "completed",
    )
    .await;
    store.close().await;

    let store = Store::open(&path).await.unwrap();
    let worker = worker(&store, Duration::from_secs(3600));
    let mut probe = store.begin().await.unwrap();
    let (id, hash, kind, expiry): (String, Vec<u8>, String, i64) = sqlx::query_as(
        "SELECT logical_id,id_hash,typeof(id_hash),expires_at FROM raddle_logical_deduplication_hashed",
    )
    .fetch_one(probe.connection())
    .await
    .unwrap();
    probe.rollback().await.unwrap();
    assert_eq!(id, KEY);
    assert_eq!(kind, "blob");
    assert_eq!(hash, Sha256::digest(KEY.as_bytes()).to_vec());
    let expiry = DateTime::from_timestamp_micros(expiry).unwrap();
    assert!(Utc::now() >= expiry);

    let repeat = send(
        &store,
        &worker,
        "tenant-a",
        Some(KEY),
        "different delivery",
        "completed",
    )
    .await;
    assert_ne!(first, repeat);
    send(
        &store,
        &worker,
        "tenant-b",
        Some(KEY),
        "same store, other tenant",
        "completed",
    )
    .await;
    assert_eq!(
        effects(&store).await,
        [("tenant-a".into(), first.to_string(), "first".into())]
    );

    let accent = send(
        &store,
        &worker,
        "tenant-a",
        Some("invoice-Jose"),
        "accent differs",
        "completed",
    )
    .await;
    let case = send(
        &store,
        &worker,
        "tenant-a",
        Some("invoice-josé"),
        "case differs",
        "completed",
    )
    .await;
    assert_eq!(
        store
            .delete_expired_logical_claims(expiry, 1)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        store
            .delete_expired_logical_claims(expiry, 1)
            .await
            .unwrap(),
        0
    );
    let reclaimed = send(
        &store,
        &worker,
        "tenant-a",
        Some(KEY),
        "after reap",
        "completed",
    )
    .await;
    send(
        &store,
        &worker,
        "tenant-a",
        Some("invoice-Jose"),
        "live after reap",
        "completed",
    )
    .await;

    send(
        &store,
        &worker,
        "tenant-a",
        Some("rollback"),
        "reject-after-write",
        "dead",
    )
    .await;
    let after_reject = send(
        &store,
        &worker,
        "tenant-a",
        Some("rollback"),
        "after rollback",
        "completed",
    )
    .await;
    send(&store, &worker, "tenant-a", None, "no logical key", "dead").await;

    let expected = [
        (first, "first"),
        (accent, "accent differs"),
        (case, "case differs"),
        (reclaimed, "after reap"),
        (after_reject, "after rollback"),
    ]
    .map(|(id, label)| ("tenant-a".into(), id.to_string(), label.to_owned()));
    assert_eq!(effects(&store).await, expected);

    store.close().await;
    directory.close().unwrap();
}
