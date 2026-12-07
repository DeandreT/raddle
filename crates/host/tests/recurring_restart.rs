//! A successor host adopts and executes an existing durable occurrence.
#![allow(clippy::unwrap_used)]

use std::{sync::Arc, time::Duration};

use chrono::{DateTime, TimeDelta, Utc};
use raddle::wire::{Codecs, WireMessage};
use raddle_host::{Host, RestartPolicy};
use raddle_postgres::{
    Delivery, DeliveryKind, HandlerFailure, JobStatus, MissedTickPolicy, RecurringSchedule,
    RecurringScheduler, RetryPolicy, ScheduleKey, Store, Worker,
};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};
use uuid::Uuid;

const TENANT: &str = "recurring";
const DESTINATION: &str = "receipt";

#[derive(Serialize, Deserialize)]
struct Receipt(i32);
impl WireMessage for Receipt {
    const NAME: &'static str = "test.recurring-restart";
    const VERSION: u32 = 1;
}

async fn connect(pool: &PgPool) -> PgPool {
    PgPoolOptions::new()
        .max_connections(3)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap()
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn successor_host_executes_the_predecessors_prescheduled_job(pool: PgPool) {
    sqlx::query(
        "CREATE TABLE recurring_effects(message_id uuid PRIMARY KEY, value integer NOT NULL)",
    )
    .execute(&pool)
    .await
    .unwrap();
    let clock: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&pool)
        .await
        .unwrap();
    // Use the scheduler's supplied clock to pre-schedule a known occurrence
    // already due by the ordinary worker's clock. No wall-clock race is needed.
    let due = clock - TimeDelta::minutes(1);
    let before = due - TimeDelta::hours(1);
    let key = ScheduleKey::new(TENANT, "fixture", "periodic").unwrap();
    let definition = RecurringSchedule::new(
        key.clone(),
        due,
        Duration::from_secs(3600),
        MissedTickPolicy::SkipMissed,
        &Receipt(42),
        &[Delivery::new(DeliveryKind::Local, DESTINATION, due)],
    )
    .unwrap()
    .prescheduled()
    .unwrap();

    let producer_pool = connect(&pool).await;
    let producer = Store::new(producer_pool.clone());
    let mut setup = producer.begin().await.unwrap();
    setup.register_recurring(&definition).await.unwrap();
    setup.commit(before).await.unwrap();
    let mut predecessor = Host::new(Duration::from_secs(5)).unwrap();
    predecessor
        .service("schedule", RestartPolicy::NEVER, {
            let producer = producer.clone();
            move |_| {
                let scheduler = RecurringScheduler::new(producer.clone());
                async move {
                    assert_eq!(scheduler.run_at(1, 1, before).await.unwrap().occurrences, 1);
                    Ok(())
                }
            }
        })
        .unwrap();
    predecessor.run().await.unwrap();
    let initial = producer.recurring_state(&key).await.unwrap().unwrap();
    assert_eq!(initial.next_due, Some(due));
    assert_eq!(initial.pending_jobs.len(), 1);
    let original = producer
        .inspect(TENANT, initial.pending_jobs[0])
        .await
        .unwrap()
        .unwrap();
    assert_eq!((original.status, original.attempts), (JobStatus::Ready, 0));
    producer_pool.close().await;

    let successor_pool = connect(&pool).await;
    let successor = Store::new(successor_pool.clone());
    let mut registration = successor.begin().await.unwrap();
    registration.register_recurring(&definition).await.unwrap();
    registration.commit(before).await.unwrap();
    let mut worker = Worker::new(successor.clone(), RetryPolicy::default());
    worker
        .handle::<Receipt, _>(DESTINATION, Codecs::default(), |receipt, scope| {
            Box::pin(async move {
                let id = scope.envelope().unwrap().unwrap().id();
                sqlx::query("INSERT INTO recurring_effects VALUES ($1, $2)")
                    .bind(id)
                    .bind(receipt.0)
                    .execute(scope.connection())
                    .await
                    .map_err(|_| HandlerFailure::Retry)?;
                Ok(())
            })
        })
        .unwrap();
    let worker = Arc::new(worker);
    let mut host = Host::new(Duration::from_secs(5)).unwrap();
    host.service("adopt-and-handle", RestartPolicy::NEVER, {
        let store = successor.clone();
        let key = key.clone();
        move |_| {
            let store = store.clone();
            let key = key.clone();
            let worker = worker.clone();
            let original_job = original.id;
            async move {
                let scheduler = RecurringScheduler::new(store.clone());
                assert_eq!(scheduler.run_at(1, 1, before).await.unwrap().occurrences, 0);
                let adopted = store.recurring_state(&key).await.unwrap().unwrap();
                assert_eq!(adopted.pending_jobs, [original_job]);
                assert_eq!(worker.run_once(1).await.unwrap(), 1);
                assert_eq!(worker.run_once(1).await.unwrap(), 0);
                Ok(())
            }
        }
    })
    .unwrap();
    host.run().await.unwrap();
    let completed = successor
        .inspect(TENANT, original.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (completed.message_id, completed.status, completed.attempts),
        (original.message_id, JobStatus::Completed, 1)
    );
    let effects: Vec<(Uuid, i32)> =
        sqlx::query_as("SELECT message_id, value FROM recurring_effects")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(effects, [(original.message_id, 42)]);
    successor_pool.close().await;
    eprintln!(
        "joined predecessor; independent successor adopted its existing job and committed exactly that message's handler effects"
    );
}
