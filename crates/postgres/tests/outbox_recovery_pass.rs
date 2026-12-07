//! Public PostgreSQL outbox recovery passes against real database locks.
#![allow(clippy::unwrap_used)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, WireMessage};
use raddle_postgres::{Delivery, DeliveryKind, JobStatus, OutboxWorker, RetryPolicy, Store};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::{sync::Notify, time::timeout};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(20);

#[derive(Serialize, Deserialize)]
struct Order(u32);

impl WireMessage for Order {
    const NAME: &'static str = "outbox.pass.order";
    const VERSION: u32 = 1;
}

#[derive(Clone, Default)]
struct Sender {
    attempts: Arc<Mutex<Vec<Uuid>>>,
    hold: Option<Arc<Hold>>,
    down_recovered: bool,
}

#[derive(Default)]
struct Hold {
    entered: Notify,
    resume: Notify,
}

impl Transport for Sender {
    async fn publish(&self, destination: &str, envelope: &Envelope) -> Result<(), TransportError> {
        self.attempts.lock().unwrap().push(envelope.id());
        match destination {
            "down" if !self.down_recovered => Err(TransportError::Transient),
            "held" => {
                let hold = self.hold.as_ref().unwrap();
                hold.entered.notify_one();
                hold.resume.notified().await;
                Ok(())
            }
            _ => Ok(()),
        }
    }
}

async fn stage(store: &Store, tenant: &str, delivery: Delivery, number: u32) -> (Uuid, Uuid) {
    let envelope = Envelope::encode(&Order(number)).unwrap();
    let mut scope = store.begin().await.unwrap();
    let ids = scope
        .stage("fixture", tenant, &envelope, &[delivery])
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    (ids[0], envelope.id())
}

async fn state(store: &Store, tenant: &str, id: Uuid) -> (JobStatus, u32) {
    let job = store.inspect(tenant, id).await.unwrap().unwrap();
    (job.status, job.attempts)
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn bounded_drain_runs_multiple_batches_and_terminates_with_only_backoff(pool: PgPool) {
    let store = Store::new(pool.clone());
    let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&pool)
        .await
        .unwrap();
    let mut failures = Vec::new();
    for number in 0..7 {
        failures.push(
            stage(
                &store,
                "busy",
                Delivery::new(DeliveryKind::Remote, "down", now - TimeDelta::hours(2)),
                number,
            )
            .await,
        );
    }
    let healthy = stage(
        &store,
        "neighbor",
        Delivery::new(DeliveryKind::Remote, "healthy", now - TimeDelta::hours(1)),
        8,
    )
    .await;
    let future = stage(
        &store,
        "neighbor",
        Delivery::new(DeliveryKind::Remote, "healthy", now + TimeDelta::hours(1)),
        9,
    )
    .await;
    let mut expired_delivery =
        Delivery::new(DeliveryKind::Remote, "healthy", now - TimeDelta::hours(2));
    expired_delivery.expires_at = Some(now - TimeDelta::hours(1));
    let mut expired = Vec::new();
    for number in 10..13 {
        expired.push(
            stage(&store, "neighbor", expired_delivery.clone(), number)
                .await
                .0,
        );
    }
    let sender = Sender::default();
    let backoff = Duration::from_secs(1800);
    let policy = RetryPolicy::try_new(backoff, backoff, WAIT).unwrap();
    let worker = OutboxWorker::new(store.clone(), sender.clone(), policy);
    let mut passes = 0;
    let report = loop {
        let report = worker.run_recovery_pass(2, WAIT).await.unwrap();
        passes += 1;
        if !report.has_more_work() || report.timed_out || passes == 4 {
            break report;
        }
    };
    assert_eq!(passes, 1);
    assert_eq!(report.claimed, 8);
    assert!(!report.has_more_work());
    assert_eq!(
        state(&store, "neighbor", healthy.0).await,
        (JobStatus::Completed, 1)
    );
    assert_eq!(
        state(&store, "neighbor", future.0).await,
        (JobStatus::Ready, 0)
    );
    for (id, _) in &failures {
        assert_eq!(state(&store, "busy", *id).await, (JobStatus::Ready, 1));
    }
    for id in expired {
        assert_eq!(state(&store, "neighbor", id).await, (JobStatus::Dead, 0));
    }
    let expected = failures
        .iter()
        .map(|(_, message)| *message)
        .chain([healthy.1])
        .collect::<std::collections::BTreeSet<_>>();
    let observed = sender.attempts.lock().unwrap().clone();
    assert_eq!(observed.len(), expected.len());
    assert_eq!(
        observed
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>(),
        expected
    );
    let next = worker.run_recovery_pass(2, WAIT).await.unwrap();
    assert_eq!(next.claimed, 0);
    assert!(!next.has_more_work());
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn older_failures_give_way_to_healthy_rows_and_wait_for_renewed_eligibility(pool: PgPool) {
    const FAILURES: u32 = 600;
    const HEALTHY: u32 = 10;
    const PASS: Duration = Duration::from_secs(60);
    const TENANT: &str = "shop";

    let store = Store::new(pool.clone());
    let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&pool)
        .await
        .unwrap();
    let mut failed = Vec::new();
    for number in 0..FAILURES {
        failed.push(
            stage(
                &store,
                TENANT,
                Delivery::new(DeliveryKind::Remote, "down", now - TimeDelta::hours(2)),
                number,
            )
            .await,
        );
    }
    let mut healthy = Vec::new();
    for number in FAILURES..FAILURES + HEALTHY {
        healthy.push(
            stage(
                &store,
                TENANT,
                Delivery::new(DeliveryKind::Remote, "healthy", now - TimeDelta::hours(1)),
                number,
            )
            .await,
        );
    }
    let sender = Sender::default();
    let retry = Duration::from_secs(1800);
    let policy = RetryPolicy::try_new(retry, retry, WAIT).unwrap();
    let worker = OutboxWorker::new(store.clone(), sender.clone(), policy);
    let first = worker.run_recovery_pass(100, PASS).await.unwrap();
    assert_eq!(first.claimed, (FAILURES + HEALTHY) as usize);
    assert!(!first.has_more_work());
    for (job, _) in &healthy {
        assert_eq!(state(&store, TENANT, *job).await, (JobStatus::Completed, 1));
    }
    let mut expected = failed
        .iter()
        .chain(&healthy)
        .map(|(_, id)| *id)
        .collect::<Vec<_>>();
    expected.sort_unstable();
    let mut observed = sender.attempts.lock().unwrap().clone();
    observed.sort_unstable();
    assert_eq!(observed, expected);

    let deferred: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM raddle_jobs WHERE tenant=$1 AND destination='down'
         AND status='ready' AND attempts=1 AND available_at >= $2",
    )
    .bind(TENANT)
    .bind(now + TimeDelta::minutes(30))
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(deferred, i64::from(FAILURES));
    let next = worker.run_recovery_pass(100, PASS).await.unwrap();
    assert_eq!(next.claimed, 0);
    assert!(!next.has_more_work());
    assert_eq!(sender.attempts.lock().unwrap().len(), expected.len());
    eprintln!(
        "600 older failures were attempted once; all ten healthy rows committed, and the immediate repeat was idle"
    );

    // Advance the fixture's eligibility, like aging a stale timestamp.
    // Keep other failed jobs in backoff while this one recovers.
    let (recovered_job, recovered_message) = failed[0];
    sqlx::query("UPDATE raddle_jobs SET available_at=clock_timestamp() WHERE id=$1")
        .bind(recovered_job)
        .execute(&pool)
        .await
        .unwrap();
    let recovered_sender = Sender {
        down_recovered: true,
        ..Sender::default()
    };
    let recovered = OutboxWorker::new(store.clone(), recovered_sender.clone(), policy)
        .run_recovery_pass(100, PASS)
        .await
        .unwrap();
    assert_eq!(recovered.claimed, 1);
    assert!(!recovered.has_more_work());
    assert_eq!(
        *recovered_sender.attempts.lock().unwrap(),
        [recovered_message]
    );
    assert_eq!(
        state(&store, TENANT, recovered_job).await,
        (JobStatus::Completed, 2)
    );

    let aged = sqlx::query(
        "UPDATE raddle_jobs SET available_at=clock_timestamp() WHERE tenant=$1
         AND destination='down' AND status='ready'",
    )
    .bind(TENANT)
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(aged.rows_affected(), u64::from(FAILURES - 1));
    let only_failures = worker.run_recovery_pass(100, PASS).await.unwrap();
    assert_eq!(only_failures.claimed, (FAILURES - 1) as usize);
    assert!(!only_failures.has_more_work());
    eprintln!(
        "one re-aged row recovered and committed at attempt two; a pass over only failures stopped after deferring the remaining 599"
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn overlapping_pass_skips_store_while_locked_row_keeps_remaining_true(pool: PgPool) {
    let remote_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let store = Store::new(pool.clone());
    let peer = Store::new(remote_pool.clone());
    let due = Utc::now() - TimeDelta::minutes(1);
    let held = stage(
        &store,
        "shop",
        Delivery::new(DeliveryKind::Remote, "held", due),
        1,
    )
    .await;
    let locked = stage(
        &store,
        "shop",
        Delivery::new(DeliveryKind::Remote, "ordinary", due),
        2,
    )
    .await;
    let mut row_lock = pool.begin().await.unwrap();
    sqlx::query("SELECT id FROM raddle_jobs WHERE id=$1 FOR UPDATE")
        .bind(locked.0)
        .fetch_one(&mut *row_lock)
        .await
        .unwrap();

    let hold = Arc::new(Hold::default());
    let first_sender = Sender {
        hold: Some(hold.clone()),
        ..Sender::default()
    };
    let peer_sender = Sender::default();
    let worker = OutboxWorker::new(store.clone(), first_sender.clone(), RetryPolicy::default());
    let contender = OutboxWorker::new(peer, peer_sender.clone(), RetryPolicy::default());

    let first_task = tokio::spawn(async move { worker.run_recovery_pass(1, WAIT).await });
    timeout(WAIT, hold.entered.notified()).await.unwrap();
    assert_eq!(state(&store, "shop", held.0).await, (JobStatus::Active, 1));
    let overlap = contender.run_recovery_pass(1, WAIT).await.unwrap();
    assert!(overlap.skipped && overlap.has_more_work());
    assert_eq!(
        (overlap.claimed, overlap.remaining, overlap.timed_out),
        (0, false, false)
    );
    assert!(peer_sender.attempts.lock().unwrap().is_empty());
    assert_eq!(state(&store, "shop", locked.0).await, (JobStatus::Ready, 0));

    hold.resume.notify_one();
    let report = timeout(WAIT, first_task).await.unwrap().unwrap().unwrap();
    assert!(!report.skipped && !report.timed_out && report.remaining);
    assert!(report.has_more_work());
    assert_eq!(report.claimed, 1);
    assert_eq!(*first_sender.attempts.lock().unwrap(), [held.1]);
    assert_eq!(
        state(&store, "shop", held.0).await,
        (JobStatus::Completed, 1)
    );
    let row_only = contender.run_recovery_pass(1, WAIT).await.unwrap();
    assert_eq!(row_only.claimed, 0);
    assert!(!row_only.skipped && row_only.remaining && row_only.has_more_work());

    row_lock.rollback().await.unwrap();
    let resumed = contender.run_recovery_pass(1, WAIT).await.unwrap();
    assert_eq!(resumed.claimed, 1);
    assert!(!resumed.has_more_work());
    assert_eq!(*peer_sender.attempts.lock().unwrap(), [locked.1]);
    assert_eq!(
        state(&store, "shop", locked.0).await,
        (JobStatus::Completed, 1)
    );
    remote_pool.close().await;
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn pass_budget_can_expire_before_store_lock_is_attempted(pool: PgPool) {
    let peer = PgPoolOptions::new()
        .max_connections(2)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let connections = [peer.acquire().await.unwrap(), peer.acquire().await.unwrap()];
    let sender = Sender::default();
    let worker = OutboxWorker::new(
        Store::new(peer.clone()),
        sender.clone(),
        RetryPolicy::default(),
    );
    let report = worker
        .run_recovery_pass(1, Duration::from_millis(25))
        .await
        .unwrap();
    assert!(report.timed_out && report.has_more_work());
    assert_eq!(
        (report.claimed, report.remaining, report.skipped),
        (0, false, false)
    );
    assert!(sender.attempts.lock().unwrap().is_empty());
    drop(connections);
    assert!(
        !worker
            .run_recovery_pass(1, WAIT)
            .await
            .unwrap()
            .has_more_work()
    );
    peer.close().await;
}
