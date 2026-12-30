//! Public file-local recovery with independent SQLite connections.
#![allow(clippy::unwrap_used)]

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use chrono::{TimeDelta, Utc};
use raddle::{
    transport::{Transport, TransportError},
    wire::{Envelope, WireMessage},
};
use raddle_sqlite::{Delivery, DeliveryKind, Error, OutboxWorker, Store};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(10);

#[derive(Serialize, Deserialize)]
struct Order(u32);
impl WireMessage for Order {
    const NAME: &'static str = "test.sqlite.pass.order";
    const VERSION: u32 = 1;
}

#[derive(Clone, Default)]
struct Sender(Arc<Mutex<Vec<Uuid>>>);
impl Transport for Sender {
    async fn publish(&self, alias: &str, message: &Envelope) -> Result<(), TransportError> {
        assert_eq!(alias, "orders");
        let mut calls = self.0.lock().unwrap();
        let first = !calls.contains(&message.id());
        calls.push(message.id());
        if message.decode::<Order>().unwrap().0 == 2 && first {
            return Err(TransportError::Transient);
        }
        Ok(())
    }
}

async fn stage(store: &Store, n: u32, delivery: Delivery) -> (Uuid, Uuid) {
    let message = Envelope::encode(&Order(n)).unwrap();
    let mut scope = store.begin().await.unwrap();
    let id = scope
        .stage("app", "tenant", &message, &[delivery])
        .await
        .unwrap()[0];
    scope.commit(Utc::now()).await.unwrap();
    (id, message.id())
}

async fn check(store: &Store, id: Uuid, status: &str, attempts: u32) {
    let job = store.inspect("tenant", id).await.unwrap().unwrap();
    assert_eq!((job.status.as_str(), job.attempts), (status, attempts));
}

#[tokio::test]
async fn skipped_pass_reports_remaining_until_successor_drains() {
    struct Contended(OutboxWorker<Sender>);

    impl Transport for Contended {
        async fn publish(&self, alias: &str, message: &Envelope) -> Result<(), TransportError> {
            // The first pass owns the file lease throughout publication.
            let skipped = self.0.run_recovery_pass(alias, 2, WAIT).await.unwrap();
            assert!(skipped.skipped && skipped.has_more_work());
            assert_eq!((skipped.claimed, skipped.terminalized), (0, 0));
            assert_eq!(message.decode::<Order>().unwrap().0, 1);
            Ok(())
        }
    }

    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("orders.db");
    let store = Store::open(&file).await.unwrap();
    store.migrate().await.unwrap();
    let peer = Store::open(&file).await.unwrap();
    let due = Delivery::new(DeliveryKind::Remote, "orders", Utc::now());
    let (first, _) = stage(&store, 1, due.clone()).await;
    let (second, message) = stage(&store, 3, due).await;
    let sender = Sender::default();
    let successor = OutboxWorker::try_new(peer.clone(), sender.clone(), WAIT).unwrap();
    let owner = OutboxWorker::try_new(store.clone(), Contended(successor), WAIT).unwrap();
    let limited = owner.run_recovery_pass("orders", 1, WAIT).await.unwrap();
    assert!(limited.limit_reached && limited.has_more_work());
    check(&store, first, "completed", 1).await;
    check(&store, second, "ready", 0).await;

    let successor = owner.into_transport().0;
    let drained = successor
        .run_recovery_pass("orders", 2, WAIT)
        .await
        .unwrap();
    assert_eq!(drained.claimed, 1);
    assert!(!drained.has_more_work());
    check(&store, second, "completed", 1).await;
    let empty = successor
        .run_recovery_pass("orders", 1, WAIT)
        .await
        .unwrap();
    assert_eq!(empty, Default::default());
    assert!(!empty.has_more_work());
    assert_eq!(sender.0.lock().unwrap().as_slice(), &[message]);
    store.close().await;
    peer.close().await;
}

#[tokio::test]
async fn bounded_batches_preserve_other_routes_and_retry_only_the_failed_identity() {
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("orders.db");
    let store = Store::open(&file).await.unwrap();
    store.migrate().await.unwrap();
    let peer = Store::open(&file).await.unwrap();
    let sender = Sender::default();
    let worker = OutboxWorker::try_new(peer.clone(), sender.clone(), WAIT).unwrap();
    let now = Utc::now();
    let due = Delivery::new(DeliveryKind::Remote, "orders", now - TimeDelta::hours(1));
    let mut expired = due.clone();
    expired.expires_at = Some(now - TimeDelta::minutes(1));
    let mut other = expired.clone();
    other.destination = "other".into();
    let (untouched, _) = stage(&store, 10, other).await;
    let (local, _) = stage(
        &store,
        11,
        Delivery::new(DeliveryKind::Local, "orders", now),
    )
    .await;
    let (future, _) = stage(
        &store,
        12,
        Delivery::new(DeliveryKind::Remote, "orders", now + TimeDelta::hours(1)),
    )
    .await;
    let (expired_id, _) = stage(&store, 13, expired).await;
    let (a, first) = stage(&store, 1, due.clone()).await;
    let (b, retry) = stage(&store, 2, due.clone()).await;
    let (c, third) = stage(&store, 3, due).await;
    for (limit, duration) in [
        (0, WAIT),
        (257, WAIT),
        (1, Duration::ZERO),
        (1, Duration::from_secs(3601)),
    ] {
        assert!(matches!(
            worker.run_recovery_pass("orders", limit, duration).await,
            Err(Error::Invalid(_))
        ));
    }
    check(&store, a, "ready", 0).await;
    let report = worker.run_recovery_pass("orders", 2, WAIT).await.unwrap();
    assert!(report.limit_reached && !report.timed_out && !report.skipped);
    assert!(report.has_more_work());
    assert_eq!((report.claimed, report.terminalized), (2, 1));
    assert_eq!(sender.0.lock().unwrap().as_slice(), &[first, retry]);
    check(&store, expired_id, "dead", 0).await;
    check(&store, a, "completed", 1).await;
    check(&store, b, "ready", 1).await;
    check(&store, c, "ready", 0).await;
    // Advance only this retry's eligibility; never edit a pass or job lease.
    let mut tx = store.begin().await.unwrap();
    let updated =
        sqlx::query("UPDATE raddle_jobs SET available_at=? WHERE id=? AND status='ready'")
            .bind(now.timestamp_millis())
            .bind(b.to_string())
            .execute(tx.connection())
            .await
            .unwrap();
    assert_eq!(updated.rows_affected(), 1);
    tx.commit(Utc::now()).await.unwrap();
    let report = worker.run_recovery_pass("orders", 4, WAIT).await.unwrap();
    assert_eq!((report.claimed, report.terminalized), (2, 0));
    assert!(!report.limit_reached && !report.timed_out && !report.skipped);
    assert!(!report.has_more_work());
    assert_eq!(
        sender.0.lock().unwrap().as_slice(),
        &[first, retry, retry, third]
    );
    check(&store, b, "completed", 2).await;
    check(&store, c, "completed", 1).await;
    for id in [untouched, local, future] {
        check(&store, id, "ready", 0).await;
    }
    store.close().await;
    peer.close().await;
}
