//! Bounded PostgreSQL durability passes through the public store and worker APIs.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_postgres::{
    Delivery, DeliveryKind, DurabilityExtension, DurabilityPass, DurabilityPassOptions,
    DurabilityProgress, DurabilityStage, DurabilityStageOutcome, DurabilityStepFuture,
    DurabilityStore, Error, HandlerFailure, JobStatus, OutboxWorker, PassRetention, RetryPolicy,
    Store, run_durability_stores,
};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::sync::Notify;
use uuid::Uuid;

const TENANT: &str = "pass";
const INBOX: &str = "inbox";

#[derive(Serialize, Deserialize)]
struct Order(i32);
impl WireMessage for Order {
    const NAME: &'static str = "test.durability-pass";
    const VERSION: u32 = 1;
}

#[derive(Clone, Copy)]
struct Sender;
impl Transport for Sender {
    async fn publish(&self, destination: &str, _: &Envelope) -> Result<(), TransportError> {
        if destination == "down" {
            return Err(TransportError::Transient);
        }
        Ok(())
    }
}

async fn stage(store: &Store, number: i32, delivery: Delivery) -> Uuid {
    let mut scope = store.begin().await.unwrap();
    let ids = scope
        .stage(
            "fixture",
            TENANT,
            &Envelope::encode(&Order(number)).unwrap(),
            &[delivery],
        )
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    ids[0]
}

async fn assert_job(store: &Store, id: Uuid, status: JobStatus, attempts: u32) {
    let job = store.inspect(TENANT, id).await.unwrap().unwrap();
    assert_eq!((job.status, job.attempts), (status, attempts));
}

fn options(max_duration: Duration) -> DurabilityPassOptions<'static> {
    DurabilityPassOptions {
        batch_size: 2,
        max_duration,
        retention: None,
    }
}

struct FailedStep;
impl DurabilityExtension for FailedStep {
    fn name(&self) -> &'static str {
        "failed-extension"
    }
    fn run<'a>(&'a self, _: &'a Store, _: u32) -> DurabilityStepFuture<'a> {
        Box::pin(async { Err(Error::Invalid("fixture extension error")) })
    }
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn recovers_outgoing_and_incoming_and_prunes_under_one_native_pass(pool: PgPool) {
    let store = Store::new(pool.clone());
    let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&pool)
        .await
        .unwrap();
    let old = now - TimeDelta::hours(2);
    let overdue = stage(&store, 1, Delivery::new(DeliveryKind::Local, INBOX, old)).await;
    let stale = store
        .claim_for(DeliveryKind::Local, INBOX, 1, Duration::from_secs(1), old)
        .await
        .unwrap()
        .pop()
        .unwrap();
    let due = stage(
        &store,
        2,
        Delivery::new(DeliveryKind::Local, INBOX, now - TimeDelta::seconds(1)),
    )
    .await;
    let future = stage(
        &store,
        3,
        Delivery::new(DeliveryKind::Local, INBOX, now + TimeDelta::hours(1)),
    )
    .await;
    let neighbor = stage(
        &store,
        4,
        Delivery::new(DeliveryKind::Local, "other-inbox", old),
    )
    .await;
    let failure = stage(&store, 5, Delivery::new(DeliveryKind::Remote, "down", old)).await;
    let sent = stage(
        &store,
        6,
        Delivery::new(DeliveryKind::Remote, "healthy", now),
    )
    .await;
    let retained = stage(
        &store,
        7,
        Delivery::new(DeliveryKind::Local, "retention-inbox", old),
    )
    .await;
    let complete = store
        .claim_for(
            DeliveryKind::Local,
            "retention-inbox",
            1,
            Duration::from_secs(20),
            old,
        )
        .await
        .unwrap()
        .pop()
        .unwrap();
    store.complete(&complete, old).await.unwrap();
    let mut scope = store.begin().await.unwrap();
    scope
        .stage_idempotent(
            "fixture",
            TENANT,
            "retention",
            &Envelope::encode(&Order(8)).unwrap(),
            &[],
        )
        .await
        .unwrap();
    scope.commit(old).await.unwrap();
    let mut pass = DurabilityPass::new(
        store.clone(),
        Sender,
        RetryPolicy::try_new(
            Duration::from_secs(120),
            Duration::from_secs(120),
            Duration::from_secs(10),
        )
        .unwrap(),
    );
    sqlx::query("CREATE TABLE handled_orders (number integer PRIMARY KEY)")
        .execute(&pool)
        .await
        .unwrap();
    pass.inbox()
        .handle::<Order, _>(INBOX, Codecs::default(), |order, scope| {
            Box::pin(async move {
                sqlx::query("INSERT INTO handled_orders VALUES ($1)")
                    .bind(order.0)
                    .execute(scope.connection())
                    .await
                    .map_err(|_| HandlerFailure::Retry)?;
                Ok(())
            })
        })
        .unwrap();
    let mut configured = options(Duration::from_secs(10));
    configured.retention = Some(PassRetention {
        tenant: TENANT,
        completed_before: Some(now),
        idempotency_before: Some(now + TimeDelta::minutes(1)),
    });
    let report = pass.run(configured, &[]).await.unwrap();
    assert!(!report.has_more_work(), "{report:?}");
    for ((stage, outcome), (expected, count)) in report.stages.iter().zip([
        (DurabilityStage::Outgoing, 2),
        (DurabilityStage::Incoming, 2),
        (DurabilityStage::CompletedRetention, 1),
        (DurabilityStage::IdempotencyRetention, 1),
    ]) {
        assert_eq!(*stage, expected);
        assert!(
            matches!(outcome, DurabilityStageOutcome::Completed(DurabilityProgress { processed, remaining: false }) if *processed == count)
        );
    }
    assert_eq!(report.stages.len(), 4);
    let handled: Vec<i32> = sqlx::query_scalar("SELECT number FROM handled_orders ORDER BY number")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(handled, [1, 2]);
    assert_job(&store, overdue, JobStatus::Completed, 2).await;
    assert_job(&store, due, JobStatus::Completed, 1).await;
    assert_job(&store, future, JobStatus::Ready, 0).await;
    assert_job(&store, neighbor, JobStatus::Ready, 0).await;
    assert_job(&store, sent, JobStatus::Completed, 1).await;
    assert_job(&store, failure, JobStatus::Ready, 1).await;
    assert!(matches!(
        store.complete(&stale, now).await,
        Err(Error::StaleClaim)
    ));
    assert!(store.inspect(TENANT, retained).await.unwrap().is_none());
    let second = pass.run(configured, &[]).await.unwrap();
    assert!(!second.has_more_work(), "{second:?}");
    assert!(second.stages.iter().all(|(_, v)| matches!(v, DurabilityStageOutcome::Completed(progress) if *progress == DurabilityProgress::default())));
}

#[derive(Default)]
struct HeldExtension(Notify);
impl DurabilityExtension for HeldExtension {
    fn name(&self) -> &'static str {
        "held-extension"
    }
    fn run<'a>(&'a self, _: &'a Store, _: u32) -> DurabilityStepFuture<'a> {
        Box::pin(async {
            self.0.notify_one();
            std::future::pending().await
        })
    }
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn competing_pass_skips_and_extension_failure_and_timeout_are_reported(pool: PgPool) {
    let peer_pool = PgPoolOptions::new()
        .max_connections(3)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let peer = Store::new(peer_pool.clone());
    let combined = DurabilityPass::new(Store::new(pool), Sender, RetryPolicy::default());
    let contender = DurabilityPass::new(peer.clone(), Sender, RetryPolicy::default());
    let outgoing = OutboxWorker::new(peer, Sender, RetryPolicy::default());
    let holding = HeldExtension::default();
    let args = options(Duration::from_secs(2));
    let ext: &[&dyn DurabilityExtension] = &[&FailedStep, &holding];
    let results = tokio::join!(combined.run(args, ext), async {
        holding.0.notified().await;
        let skipped = contender.run(args, &[]).await.unwrap();
        assert!(skipped.skipped && skipped.has_more_work() && skipped.stages.is_empty());
        let skipped_outgoing = outgoing
            .run_recovery_pass(2, Duration::from_secs(2))
            .await
            .unwrap();
        assert!(skipped_outgoing.skipped && skipped_outgoing.has_more_work());
    });
    let report = results.0.unwrap();
    assert!(report.timed_out && report.has_more_work());
    assert!(matches!(
        report.stages[2],
        (
            DurabilityStage::Extension("failed-extension"),
            DurabilityStageOutcome::Failed(_)
        )
    ));
    assert!(matches!(
        report.stages[3],
        (
            DurabilityStage::Extension("held-extension"),
            DurabilityStageOutcome::TimedOut
        )
    ));
    assert!(!contender.run(args, &[]).await.unwrap().has_more_work());
    peer_pool.close().await;
}

struct LoseLock(PgPool);
impl DurabilityExtension for LoseLock {
    fn name(&self) -> &'static str {
        "lose-lock"
    }
    fn run<'a>(&'a self, _: &'a Store, _: u32) -> DurabilityStepFuture<'a> {
        Box::pin(async {
            let pid: i32 = sqlx::query_scalar(
                "SELECT pid FROM pg_locks WHERE locktype='advisory' AND granted AND
                 database=(SELECT oid FROM pg_database WHERE datname=current_database())",
            )
            .fetch_one(&self.0)
            .await?;
            let stopped: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1, 1000)")
                .bind(pid)
                .fetch_one(&self.0)
                .await?;
            assert!(stopped);
            Ok(DurabilityProgress::default())
        })
    }
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn lost_lock_session_is_reported_and_later_stages_do_not_run(pool: PgPool) {
    let pass = DurabilityPass::new(Store::new(pool.clone()), Sender, RetryPolicy::default());
    let args = options(Duration::from_secs(10));
    let report = pass
        .run(args, &[&LoseLock(pool), &FailedStep])
        .await
        .unwrap();
    assert!(
        report.lock_error.is_some() && report.has_more_work(),
        "{report:?}"
    );
    assert!(matches!(
        report.stages[3],
        (
            DurabilityStage::Extension("failed-extension"),
            DurabilityStageOutcome::NotRun
        )
    ));
    assert!(!pass.run(args, &[]).await.unwrap().has_more_work());
}

#[derive(Default)]
struct GateExtension {
    entered: Notify,
    finish: Notify,
}

impl DurabilityExtension for GateExtension {
    fn name(&self) -> &'static str {
        "gate"
    }

    fn run<'a>(&'a self, _: &'a Store, _: u32) -> DurabilityStepFuture<'a> {
        Box::pin(async {
            self.entered.notify_one();
            self.finish.notified().await;
            Ok(DurabilityProgress::default())
        })
    }
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires two disposable PostgreSQL databases via DATABASE_URL and RADDLE_SECOND_DATABASE_URL"]
async fn all_store_pass_keeps_skips_local_and_respects_the_shared_deadline(pool: PgPool) {
    let secondary_pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&std::env::var("RADDLE_SECOND_DATABASE_URL").unwrap())
        .await
        .unwrap();
    let first_db: String = sqlx::query_scalar("SELECT current_database()")
        .fetch_one(&pool)
        .await
        .unwrap();
    let second_db: String = sqlx::query_scalar("SELECT current_database()")
        .fetch_one(&secondary_pool)
        .await
        .unwrap();
    assert_ne!(first_db, second_db);
    let primary = Store::new(pool);
    let secondary = Store::new(secondary_pool.clone());
    secondary.migrate().await.unwrap();
    let first = DurabilityPass::new(primary.clone(), Sender, RetryPolicy::default());
    let second = DurabilityPass::new(secondary.clone(), Sender, RetryPolicy::default());
    let mut stores = [
        DurabilityStore {
            name: "primary",
            pass: &first,
            retention: None,
            extensions: &[],
        },
        DurabilityStore {
            name: "ancillary",
            pass: &second,
            retention: None,
            extensions: &[],
        },
    ];
    let gate = GateExtension::default();
    let bound = Duration::from_secs(15);
    let pending = stage(
        &secondary,
        10,
        Delivery::new(DeliveryKind::Remote, "receipt", Utc::now()),
    )
    .await;
    let gated: &[&dyn DurabilityExtension] = &[&gate];
    let (original, ()) = tokio::join!(first.run(options(bound), gated), async {
        gate.entered.notified().await;
        let report = run_durability_stores(&stores, 2, bound).await.unwrap();
        assert!(report.has_more_work() && !report.timed_out);
        assert_eq!(
            (report.stores[0].0, report.stores[1].0),
            ("primary", "ancillary")
        );
        let primary_report = report.stores[0].1.as_ref().unwrap();
        assert!(primary_report.skipped && primary_report.stages.is_empty());
        assert!(!report.stores[1].1.as_ref().unwrap().has_more_work());
        assert_job(&secondary, pending, JobStatus::Completed, 1).await;
        gate.finish.notify_one();
    });
    assert!(!original.unwrap().has_more_work());

    let next = stage(
        &secondary,
        11,
        Delivery::new(DeliveryKind::Remote, "receipt", Utc::now()),
    )
    .await;
    let holding = HeldExtension::default();
    let held_steps: &[&dyn DurabilityExtension] = &[&holding];
    stores[0].extensions = held_steps;
    let report = run_durability_stores(&stores, 2, Duration::from_secs(2))
        .await
        .unwrap();
    assert!(report.timed_out && report.has_more_work());
    assert!(report.stores[0].1.as_ref().unwrap().timed_out);
    assert!(report.stores[1].1.is_none(), "{report:?}");
    assert_job(&secondary, next, JobStatus::Ready, 0).await;
    stores[0].extensions = &[];
    assert!(
        !run_durability_stores(&stores, 2, bound)
            .await
            .unwrap()
            .has_more_work()
    );
    assert_job(&secondary, next, JobStatus::Completed, 1).await;
    secondary_pool.close().await;
}
