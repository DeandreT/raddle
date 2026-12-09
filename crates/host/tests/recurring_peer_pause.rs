//! A peer pauses a tracked future job while the predecessor's prior job is live.
#![allow(clippy::unwrap_used)]

use std::{sync::Arc, time::Duration};

use chrono::{DateTime, TimeDelta, Utc};
use raddle::wire::{Codecs, WireMessage};
use raddle_host::{Host, PollSettings, RestartPolicy};
use raddle_postgres::{
    Delivery, DeliveryKind, HandlerFailure, JobStatus, MissedTickPolicy, RecurringSchedule,
    RecurringScheduler, RetryPolicy, ScheduleKey, Store, Worker,
};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::sync::Notify;
use uuid::Uuid;

const TENANT: &str = "recurring";
const DESTINATION: &str = "ticks";
const WAIT: Duration = Duration::from_secs(15);

#[derive(Deserialize, Serialize)]
struct Tick;
impl WireMessage for Tick {
    const NAME: &'static str = "test.recurring-peer-pause";
    const VERSION: u32 = 1;
}

#[derive(Default)]
struct Gate {
    entered: Notify,
    release: Notify,
}

async fn clock(pool: &PgPool) -> DateTime<Utc> {
    sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(pool)
        .await
        .unwrap()
}

fn worker(store: Store, gate: Option<Arc<Gate>>, executed: Arc<Notify>) -> Worker {
    let mut owner = Worker::new(store, RetryPolicy::default());
    owner
        .handle(DESTINATION, Codecs::default(), move |_: Tick, scope| {
            let (gate, executed) = (gate.clone(), executed.clone());
            Box::pin(async move {
                if let Some(gate) = gate {
                    gate.entered.notify_one();
                    gate.release.notified().await;
                }
                let envelope = scope.envelope().unwrap().unwrap();
                sqlx::query("INSERT INTO recurring_peer_effect VALUES ($1,$2,clock_timestamp())")
                    .bind(envelope.id())
                    .bind(envelope.created_at())
                    .execute(scope.connection())
                    .await
                    .map_err(|_| HandlerFailure::Retry)?;
                executed.notify_one();
                Ok(())
            })
        })
        .unwrap();
    owner
}

fn host_worker(worker: Worker) -> Host {
    let mut host = Host::new(WAIT).unwrap();
    let settings = PollSettings::new(1, Duration::from_millis(20)).unwrap();
    let worker = Arc::new(worker);
    host.messaging_service("ticks", RestartPolicy::NEVER, move |context| {
        let worker = worker.clone();
        async move { raddle_host::postgres_worker(&worker, settings, context).await }
    })
    .unwrap();
    host
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn peer_pause_cancels_the_next_job_while_prior_work_joins_and_restart_resumes_strictly_later(
    pool: PgPool,
) {
    sqlx::query(
        "CREATE TABLE recurring_peer_effect (id uuid PRIMARY KEY, due timestamptz NOT NULL, executed_at timestamptz NOT NULL)",
    ).execute(&pool).await.unwrap();
    let connect = || {
        PgPoolOptions::new()
            .max_connections(4)
            .connect_with(pool.connect_options().as_ref().clone())
    };
    let predecessor_pool = connect().await.unwrap();
    let peer_pool = connect().await.unwrap();
    let predecessor = Store::new(predecessor_pool.clone());
    let peer = Store::new(peer_pool.clone());
    let due = clock(&pool).await - TimeDelta::seconds(1);
    let before = due - TimeDelta::seconds(1);
    let key = ScheduleKey::new(TENANT, "peer", "periodic").unwrap();
    let definition = RecurringSchedule::new(
        key.clone(),
        due,
        Duration::from_secs(6),
        MissedTickPolicy::SkipMissed,
        &Tick,
        &[Delivery::new(DeliveryKind::Local, DESTINATION, due)],
    )
    .unwrap()
    .prescheduled()
    .unwrap();
    let mut registration = predecessor.begin().await.unwrap();
    registration.register_recurring(&definition).await.unwrap();
    registration.commit(before).await.unwrap();
    let scheduler = RecurringScheduler::new(predecessor.clone());
    assert_eq!(scheduler.run_at(1, 1, before).await.unwrap().occurrences, 1);
    let original = predecessor
        .recurring_state(&key)
        .await
        .unwrap()
        .unwrap()
        .pending_jobs[0];
    let gate = Arc::new(Gate::default());
    let host = host_worker(worker(
        predecessor.clone(),
        Some(gate.clone()),
        Arc::new(Notify::new()),
    ));
    let stop = host.handle();
    let joined = tokio::spawn(host.run());
    tokio::time::timeout(WAIT, gate.entered.notified())
        .await
        .unwrap();
    let original_job = peer.inspect(TENANT, original).await.unwrap().unwrap();
    assert_eq!(
        (original_job.status, original_job.attempts),
        (JobStatus::Active, 1)
    );
    assert_eq!(scheduler.run_at(1, 1, due).await.unwrap().occurrences, 1);
    let next = peer.recurring_state(&key).await.unwrap().unwrap();
    assert_eq!(next.next_due, Some(due + TimeDelta::seconds(6)));
    let cancelled = next.pending_jobs[0];
    assert_ne!(cancelled, original);

    let mut control = Host::new(WAIT).unwrap();
    control
        .service("pause", RestartPolicy::NEVER, {
            let (key, peer) = (key.clone(), peer.clone());
            move |_| {
                let (key, peer) = (key.clone(), peer.clone());
                async move {
                    let mut command = peer.begin().await.unwrap();
                    assert!(command.pause_recurring(&key).await.unwrap());
                    command.commit(Utc::now()).await.unwrap();
                    Ok(())
                }
            }
        })
        .unwrap();
    control.run().await.unwrap();
    let paused = peer.recurring_state(&key).await.unwrap().unwrap();
    assert!(paused.paused_at.is_some());
    assert!(paused.pending_jobs.is_empty());
    assert!(peer.inspect(TENANT, cancelled).await.unwrap().is_none());
    assert_eq!(
        peer.inspect(TENANT, original)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Active
    );

    stop.shutdown();
    assert!(!joined.is_finished());
    gate.release.notify_one();
    tokio::time::timeout(WAIT, joined)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        peer.inspect(TENANT, original)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Completed
    );
    predecessor_pool.close().await;

    let successor_pool = connect().await.unwrap();
    let successor = Store::new(successor_pool.clone());
    let mut registration = successor.begin().await.unwrap();
    registration.register_recurring(&definition).await.unwrap();
    registration.commit(Utc::now()).await.unwrap();
    assert_eq!(
        successor
            .recurring_state(&key)
            .await
            .unwrap()
            .unwrap()
            .paused_at,
        paused.paused_at
    );
    let successor_scheduler = RecurringScheduler::new(successor.clone());
    assert_eq!(
        successor_scheduler
            .run_at(1, 1, clock(&pool).await)
            .await
            .unwrap()
            .occurrences,
        0
    );
    let fired = Arc::new(Notify::new());
    let owner = worker(successor.clone(), None, fired.clone());
    assert_eq!(owner.run_once(1).await.unwrap(), 0);
    let resume_at = clock(&peer_pool).await;
    let mut command = peer.begin().await.unwrap();
    assert!(command.resume_recurring_at(&key, resume_at).await.unwrap());
    command.commit(resume_at).await.unwrap();
    let resumed = successor
        .recurring_state(&key)
        .await
        .unwrap()
        .unwrap()
        .next_due
        .unwrap();
    assert!(resumed > resume_at);
    assert_eq!(
        successor_scheduler
            .run_at(1, 1, resume_at)
            .await
            .unwrap()
            .occurrences,
        1
    );
    let next_id = successor
        .recurring_state(&key)
        .await
        .unwrap()
        .unwrap()
        .pending_jobs[0];
    assert_ne!(next_id, original);
    let successor_host = host_worker(owner);
    let stop = successor_host.handle();
    let joined = tokio::spawn(successor_host.run());
    tokio::time::timeout(WAIT, fired.notified()).await.unwrap();
    stop.shutdown();
    joined.await.unwrap().unwrap();
    let resumed_job = peer.inspect(TENANT, next_id).await.unwrap().unwrap();
    assert_eq!(
        (resumed_job.status, resumed_job.attempts),
        (JobStatus::Completed, 1)
    );
    let execution: Vec<(Uuid, DateTime<Utc>, DateTime<Utc>)> =
        sqlx::query_as("SELECT id,due,executed_at FROM recurring_peer_effect ORDER BY executed_at")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(execution.len(), 2);
    assert_eq!(
        (execution[0].0, execution[1].0),
        (original_job.message_id, resumed_job.message_id)
    );
    assert_eq!(execution[1].1, resumed);
    assert!(execution[1].2 >= resumed);
    successor_pool.close().await;
    peer_pool.close().await;
    println!(
        "peer cancelled a distinct future occurrence while the active handler committed; joined restart preserved pause and executed once at the strictly future resumed time"
    );
}
