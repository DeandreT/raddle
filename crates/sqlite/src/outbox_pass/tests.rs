//! Short leases use the production renewal and takeover paths on real files.
#![allow(clippy::unwrap_used)]

use std::sync::Arc;

use raddle::{
    transport::TransportError,
    wire::{Envelope, WireMessage},
};
use serde::{Deserialize, Serialize};
use tokio::{sync::Notify, time::timeout};

use super::*;
use crate::{Delivery, DeliveryKind};

const SHORT: Duration = Duration::from_millis(800);
const WAIT: Duration = Duration::from_secs(8);

#[derive(Serialize, Deserialize)]
struct Work(u32);
impl WireMessage for Work {
    const NAME: &'static str = "sqlite.pass.work";
    const VERSION: u32 = 1;
}

#[derive(Clone, Default)]
struct Gate {
    entered: Arc<Notify>,
    resume: Arc<Notify>,
}

impl Transport for Gate {
    async fn publish(&self, _: &str, _: &Envelope) -> Result<(), TransportError> {
        self.entered.notify_one();
        self.resume.notified().await;
        Ok(())
    }
}

async fn stores() -> (tempfile::TempDir, Store, Store) {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("pass.db");
    let left = Store::open(&file).await.unwrap();
    left.migrate().await.unwrap();
    let right = Store::new(
        sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(3)
            .connect_with(sqlx::sqlite::SqliteConnectOptions::new().filename(&file))
            .await
            .unwrap(),
    );
    (dir, left, right)
}

async fn stage(store: &Store, n: u32) -> Uuid {
    let mut tx = store.begin().await.unwrap();
    let message = Envelope::encode(&Work(n)).unwrap();
    let delivery = Delivery::new(DeliveryKind::Remote, "orders", Utc::now());
    let id = tx
        .stage("fixture", "tenant", &message, &[delivery])
        .await
        .unwrap()[0];
    tx.commit(Utc::now()).await.unwrap();
    id
}

async fn acquire(store: &Store, ttl: Duration) -> Lease {
    let mut tx = store.pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
    let lease = Lease::acquire(&mut tx, ttl, Instant::now() + WAIT)
        .await
        .unwrap()
        .unwrap();
    tx.commit().await.unwrap();
    lease
}

#[tokio::test]
async fn abandoned_owner_cannot_renew_claim_or_release_over_a_successor() {
    let (_dir, left, right) = stores().await;
    let id = stage(&left, 1).await;
    let stale = acquire(&left, SHORT).await;
    // No renewal and no clock or lock-row manipulation.
    sleep(SHORT + Duration::from_millis(100)).await;
    let next = acquire(&right, TTL).await;
    // Occupy one physical connection while the successor still owns the file.
    let reserved = right.pool.acquire().await.unwrap();
    assert_ne!(stale.owner, next.owner);
    assert!(matches!(
        left.claim_pass("orders", WAIT, &stale).await,
        Err(Error::StaleOutboxPass)
    ));
    assert!(matches!(
        stale.release(&left).await,
        Err(Error::StaleOutboxPass)
    ));
    let other = OutboxWorker::try_new(left.clone(), Gate::default(), WAIT).unwrap();
    assert!(
        other
            .run_recovery_pass("other", 1, WAIT)
            .await
            .unwrap()
            .skipped
    );
    assert_eq!(
        left.inspect("tenant", id).await.unwrap().unwrap().attempts,
        0
    );
    next.release(&right).await.unwrap();
    drop(reserved);
    assert!(
        !other
            .run_recovery_pass("other", 1, WAIT)
            .await
            .unwrap()
            .skipped
    );
    left.close().await;
    right.close().await;
}

#[tokio::test]
async fn exhausted_writer_wait_never_admits_a_job() {
    let (_dir, left, right) = stores().await;
    let id = stage(&left, 1).await;
    let writer = left.begin().await.unwrap();
    let peer = OutboxWorker::try_new(right.clone(), Gate::default(), WAIT).unwrap();
    let report = timeout(
        Duration::from_secs(2),
        peer.run_recovery_pass("orders", 1, Duration::from_millis(50)),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(report.timed_out && !report.skipped);
    assert_eq!((report.claimed, report.terminalized), (0, 0));
    writer.commit(Utc::now()).await.unwrap();
    let job = right.inspect("tenant", id).await.unwrap().unwrap();
    assert_eq!((job.status.as_str(), job.attempts), ("ready", 0));
    assert!(
        !peer
            .run_recovery_pass("other", 1, WAIT)
            .await
            .unwrap()
            .skipped
    );
    left.close().await;
    right.close().await;
}

#[tokio::test]
async fn renewal_covers_a_slow_send_and_budget_stops_the_next_claim() {
    let (_dir, left, right) = stores().await;
    let first = stage(&left, 1).await;
    let pending = stage(&left, 2).await;
    let gate = Gate::default();
    let worker = OutboxWorker::try_new(left.clone(), gate.clone(), WAIT).unwrap();
    let peer = OutboxWorker::try_new(right.clone(), Gate::default(), WAIT).unwrap();
    let run = worker.run_pass("orders", 3, Instant::now() + SHORT, SHORT);
    let compete = async {
        gate.entered.notified().await;
        sleep(SHORT * 2).await;
        assert!(
            peer.run_recovery_pass("other", 1, WAIT)
                .await
                .unwrap()
                .skipped
        );
        gate.resume.notify_one();
    };
    let (result, ()) = timeout(WAIT, async { tokio::join!(run, compete) })
        .await
        .unwrap();
    let report = result.unwrap();
    assert!(report.timed_out);
    assert_eq!(report.claimed, 1);
    assert_eq!(
        right
            .inspect("tenant", first)
            .await
            .unwrap()
            .unwrap()
            .status,
        "completed"
    );
    assert_eq!(
        right
            .inspect("tenant", pending)
            .await
            .unwrap()
            .unwrap()
            .attempts,
        0
    );
    assert!(
        !peer
            .run_recovery_pass("other", 1, WAIT)
            .await
            .unwrap()
            .skipped
    );
    left.close().await;
    right.close().await;
}

#[tokio::test]
async fn backdated_work_committed_during_publication_waits_for_the_next_pass() {
    let (_dir, left, right) = stores().await;
    stage(&left, 1).await;
    let gate = Gate::default();
    let worker = OutboxWorker::try_new(right.clone(), gate.clone(), WAIT).unwrap();
    let insert = async {
        gate.entered.notified().await;
        let mut tx = left.begin().await.unwrap();
        let delivery = Delivery::new(
            DeliveryKind::Remote,
            "orders",
            Utc::now() - chrono::TimeDelta::hours(1),
        );
        let id = tx
            .stage(
                "fixture",
                "tenant",
                &Envelope::encode(&Work(2)).unwrap(),
                &[delivery],
            )
            .await
            .unwrap()[0];
        tx.commit(Utc::now()).await.unwrap();
        gate.resume.notify_one();
        id
    };
    let (result, id) = timeout(WAIT, async {
        tokio::join!(worker.run_recovery_pass("orders", 3, WAIT), insert)
    })
    .await
    .unwrap();
    let report = result.unwrap();
    assert_eq!(report.claimed, 1);
    assert!(!report.timed_out && !report.limit_reached);
    assert_eq!(
        left.inspect("tenant", id).await.unwrap().unwrap().attempts,
        0
    );
    gate.resume.notify_one();
    assert_eq!(
        worker
            .run_recovery_pass("orders", 3, WAIT)
            .await
            .unwrap()
            .claimed,
        1
    );
    assert_eq!(
        left.inspect("tenant", id).await.unwrap().unwrap().status,
        "completed"
    );
    left.close().await;
    right.close().await;
}

#[tokio::test]
async fn dropped_pass_stops_renewing_but_keeps_the_accepted_job_lease() {
    let (_dir, left, right) = stores().await;
    let id = stage(&left, 1).await;
    let gate = Gate::default();
    let worker = OutboxWorker::try_new(left.clone(), gate.clone(), WAIT).unwrap();
    let peer = OutboxWorker::try_new(right.clone(), Gate::default(), WAIT).unwrap();
    timeout(WAIT, async {
        tokio::select! {
            result = worker.run_pass("orders", 2, Instant::now()+WAIT, SHORT) => panic!("{result:?}"),
            () = gate.entered.notified() => {}
        }
    }).await.unwrap();
    assert!(
        peer.run_recovery_pass("orders", 1, WAIT)
            .await
            .unwrap()
            .skipped
    );
    sleep(SHORT + Duration::from_millis(100)).await;
    let report = peer.run_recovery_pass("orders", 1, WAIT).await.unwrap();
    assert!(!report.skipped);
    assert_eq!(report.claimed, 0);
    let job = right.inspect("tenant", id).await.unwrap().unwrap();
    assert_eq!((job.status.as_str(), job.attempts), ("active", 1));
    left.close().await;
    right.close().await;
}
