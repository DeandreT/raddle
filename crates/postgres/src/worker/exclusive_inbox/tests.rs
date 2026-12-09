#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use raddle::wire::{Codecs, Envelope, WireMessage};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Row, postgres::PgPoolOptions};
use tokio::sync::Notify;
use uuid::Uuid;

use crate::{Claim, Delivery, DeliveryKind, Error, JobStatus, RetryPolicy, Store, Worker};

const WAIT: Duration = Duration::from_secs(30);

#[derive(Deserialize, Serialize)]
struct Work(i32);

impl WireMessage for Work {
    const NAME: &'static str = "exclusive.interrupted";
    const VERSION: u32 = 1;
}

async fn stage(store: &Store, tenant: &str, kind: DeliveryKind, value: i32) -> Uuid {
    let now = Utc::now();
    let mut scope = store.begin().await.unwrap();
    let id = scope
        .stage_received(
            "fixture",
            tenant,
            &Envelope::encode(&Work(value)).unwrap(),
            &[Delivery::new(kind, "orders", now)],
        )
        .await
        .unwrap()[0];
    scope.commit(now).await.unwrap();
    id
}

async fn settled_values(pool: &PgPool) -> Vec<i32> {
    sqlx::query_scalar("SELECT value FROM business ORDER BY value")
        .fetch_all(pool)
        .await
        .unwrap()
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn interrupted_exclusive_handler_leaves_a_claim_that_only_its_listener_can_release(
    pool: PgPool,
) {
    sqlx::query("CREATE TABLE business(value integer PRIMARY KEY)")
        .execute(&pool)
        .await
        .unwrap();
    let peer = PgPoolOptions::new()
        .max_connections(3)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let store = Store::new(pool);
    let successor = Store::new(peer.clone());
    let target = stage(&store, "a", DeliveryKind::ExclusiveInbox, 1).await;
    let neighbor = stage(&store, "b", DeliveryKind::ExclusiveInbox, 2).await;
    let ordinary = stage(&store, "a", DeliveryKind::Local, 3).await;

    let entered = Arc::new(Notify::new());
    let policy = RetryPolicy::try_new(WAIT, WAIT, Duration::from_secs(20)).unwrap();
    let mut worker = Worker::new(store, policy);
    worker
        .handle::<Work, _>("orders", Codecs::default(), {
            let entered = entered.clone();
            move |work, scope| {
                let entered = entered.clone();
                Box::pin(async move {
                    sqlx::query("INSERT INTO business VALUES($1)")
                        .bind(work.0)
                        .execute(scope.connection())
                        .await
                        .unwrap();
                    entered.notify_one();
                    std::future::pending().await
                })
            }
        })
        .unwrap();
    let mut prior_listener = worker.into_exclusive_inbox("a", "orders").unwrap();
    let task = tokio::spawn(async move { prior_listener.run_once().await });
    tokio::time::timeout(WAIT, entered.notified())
        .await
        .unwrap();

    // The handler never receives the raw job capability. Capture the actually
    // issued token inside this crate's test to exercise public stale settlement.
    let row = sqlx::query("SELECT * FROM raddle_jobs WHERE id=$1")
        .bind(target)
        .fetch_one(&peer)
        .await
        .unwrap();
    assert_eq!(row.get::<&str, _>("status"), "active");
    let old = Claim::from_row(&row, None, None).unwrap();
    let deadline: DateTime<Utc> = row.get("lease_until");
    assert_eq!((old.generation, old.attempts), (1, 1));
    let mut next_worker = Worker::new(successor.clone(), RetryPolicy::default());
    next_worker
        .handle::<Work, _>("orders", Codecs::default(), {
            let old = old.clone();
            let successor = successor.clone();
            move |work, scope| {
                let old = old.clone();
                let successor = successor.clone();
                Box::pin(async move {
                    // This is the new handler, with its claim already committed
                    // and its execution fence held. Even a supplied time before
                    // the former deadline cannot bypass the generation fence.
                    assert!(matches!(
                        successor
                            .complete(&old, deadline - chrono::TimeDelta::seconds(1))
                            .await,
                        Err(Error::StaleClaim)
                    ));
                    sqlx::query("INSERT INTO business VALUES($1)")
                        .bind(work.0)
                        .execute(scope.connection())
                        .await
                        .unwrap();
                    Ok(())
                })
            }
        })
        .unwrap();
    let mut listener = next_worker.into_exclusive_inbox("a", "orders").unwrap();
    assert_eq!(listener.release_abandoned(1).await.unwrap(), 0);
    assert!(!listener.run_once().await.unwrap());

    // Cancel the real handler after its write, with no job mutation or lease
    // manipulation by the test. Join the endpoint lock to confirm rollback.
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let mut barrier = peer.begin().await.unwrap();
    sqlx::query("SET LOCAL statement_timeout='5s'")
        .execute(&mut *barrier)
        .await
        .unwrap();
    let key = listener.lock_key(&mut barrier).await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(key)
        .execute(&mut *barrier)
        .await
        .unwrap();
    barrier.rollback().await.unwrap();
    assert!(settled_values(&peer).await.is_empty());
    let committed: (Uuid, i64, DateTime<Utc>) = sqlx::query_as(
        "SELECT owner,generation,lease_until FROM raddle_jobs WHERE id=$1 AND status='active'",
    )
    .bind(target)
    .fetch_one(&peer)
    .await
    .unwrap();
    assert_eq!(committed, (old.owner, old.generation, deadline));
    assert_eq!(listener.release_abandoned(1).await.unwrap(), 0);

    tokio::time::timeout(
        WAIT,
        sqlx::query("SELECT pg_sleep(GREATEST(0, EXTRACT(EPOCH FROM ($1::timestamptz - clock_timestamp())))::double precision + 0.01)")
            .bind(deadline)
            .execute(&peer),
    )
    .await
    .unwrap()
    .unwrap();
    let mut general = Worker::new(successor.clone(), RetryPolicy::default());
    general
        .handle::<Work, _>("orders", Codecs::default(), |work, scope| {
            Box::pin(async move {
                assert_eq!(work.0, 3, "general worker received an exclusive delivery");
                sqlx::query("INSERT INTO business VALUES($1)")
                    .bind(work.0)
                    .execute(scope.connection())
                    .await
                    .unwrap();
                Ok(())
            })
        })
        .unwrap();
    assert_eq!(general.run_once(10).await.unwrap(), 1);
    assert_eq!(general.run_once(10).await.unwrap(), 0);
    assert_eq!(
        successor
            .inspect("a", ordinary)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Completed
    );
    assert!(
        successor
            .claim_policy_for("orders", 10, WAIT, Utc::now())
            .await
            .unwrap()
            .is_empty()
    );
    let mut neighbor_worker = Worker::new(successor.clone(), RetryPolicy::default());
    neighbor_worker
        .handle::<Work, _>("orders", Codecs::default(), |work, scope| {
            Box::pin(async move {
                sqlx::query("INSERT INTO business VALUES($1)")
                    .bind(work.0)
                    .execute(scope.connection())
                    .await
                    .unwrap();
                Ok(())
            })
        })
        .unwrap();
    let mut other_binding = neighbor_worker.into_exclusive_inbox("b", "orders").unwrap();
    assert_eq!(other_binding.release_abandoned(1).await.unwrap(), 0);
    assert!(other_binding.run_once().await.unwrap());
    assert_eq!(
        successor
            .inspect("b", neighbor)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Completed
    );

    listener.set_accepting(false);
    assert_eq!(listener.release_abandoned(1).await.unwrap(), 0);
    assert!(!listener.run_once().await.unwrap());
    assert_eq!(
        successor
            .inspect("a", target)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Active
    );
    listener.set_accepting(true);
    assert!(!listener.run_once().await.unwrap());
    assert_eq!(listener.release_abandoned(1).await.unwrap(), 1);
    assert_eq!(listener.release_abandoned(1).await.unwrap(), 0);
    let released = sqlx::query("SELECT * FROM raddle_jobs WHERE id=$1")
        .bind(target)
        .fetch_one(&peer)
        .await
        .unwrap();
    assert_eq!(released.get::<&str, _>("status"), "ready");
    assert_eq!(released.get::<i32, _>("attempts"), old.attempts);
    assert_eq!(released.get::<i64, _>("generation"), old.generation);
    assert_eq!(released.get::<Option<Uuid>, _>("owner"), None);
    assert_eq!(
        released.get::<Option<DateTime<Utc>>, _>("lease_until"),
        None
    );
    assert_eq!(released.get::<Vec<u8>, _>("envelope"), old.envelope);
    assert!(matches!(
        successor
            .complete(&old, deadline - chrono::TimeDelta::seconds(1))
            .await,
        Err(Error::StaleClaim)
    ));
    assert!(listener.run_once().await.unwrap());
    assert!(!listener.run_once().await.unwrap());
    let final_row: (String, i32, i64) =
        sqlx::query_as("SELECT status,attempts,generation FROM raddle_jobs WHERE id=$1")
            .bind(target)
            .fetch_one(&peer)
            .await
            .unwrap();
    assert_eq!(final_row, ("completed".into(), 2, 2));
    assert_eq!(settled_values(&peer).await, [1, 2, 3]);
    peer.close().await;
}
