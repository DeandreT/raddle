//! Broker-free exclusive listeners against a disposable PostgreSQL store.
#![allow(clippy::unwrap_used)]

use std::{sync::Arc, time::Duration};

use chrono::{DateTime, TimeDelta, Utc};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_postgres::{
    Delivery, DeliveryKind, Error, HandlerFailure, JobStatus, LogicalDeduplicationMode,
    RetryPolicy, Store, Worker,
};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::sync::Notify;
use uuid::Uuid;

#[path = "exclusive_inbox/assigned.rs"]
mod assigned;

const EXCLUSIVE: DeliveryKind = DeliveryKind::ExclusiveInbox;
const LOCAL: DeliveryKind = DeliveryKind::Local;
const WAIT: Duration = Duration::from_secs(10);

#[derive(Serialize, Deserialize)]
struct Work {
    value: i32,
    reject: bool,
}

impl WireMessage for Work {
    const NAME: &'static str = "exclusive.work";
    const VERSION: u32 = 1;
}

async fn stage(
    store: &Store,
    tenant: &str,
    kind: DeliveryKind,
    destination: &str,
    now: DateTime<Utc>,
    value: i32,
    reject: bool,
) -> Uuid {
    let mut scope = store.begin().await.unwrap();
    let id = scope
        .stage_received(
            "fixture",
            tenant,
            &Envelope::encode(&Work { value, reject }).unwrap(),
            &[Delivery::new(kind, destination, now)],
        )
        .await
        .unwrap()[0];
    scope.commit(now).await.unwrap();
    id
}

fn worker(store: &Store, destinations: &[&str]) -> Worker {
    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    for destination in destinations {
        worker
            .handle::<Work, _>(destination, Codecs::default(), |work, scope| {
                Box::pin(async move {
                    sqlx::query("INSERT INTO business(value,tenant) VALUES($1,$2)")
                        .bind(work.value)
                        .bind(scope.tenant().unwrap().to_owned())
                        .execute(scope.connection())
                        .await
                        .unwrap();
                    if work.reject {
                        return Err(HandlerFailure::Reject);
                    }
                    Ok(())
                })
            })
            .unwrap();
    }
    worker
}

async fn jobs(pool: &PgPool, ids: &[Uuid]) -> Vec<(String, i32, i64, Option<Uuid>)> {
    sqlx::query_as(
        "SELECT status,attempts,generation,owner FROM raddle_jobs WHERE id=ANY($1)
         ORDER BY sequence",
    )
    .bind(ids)
    .fetch_all(pool)
    .await
    .unwrap()
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn exclusive_listener_uses_configured_logical_claims_in_its_transaction(pool: PgPool) {
    let store = Store::new(pool.clone())
        .with_logical_deduplication_mode(LogicalDeduplicationMode::CompareByString);
    store.enable_logical_deduplication().await.unwrap();
    sqlx::query("CREATE TABLE business(value integer PRIMARY KEY)")
        .execute(&pool)
        .await
        .unwrap();
    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    worker
        .handle_deduplicated::<Work, _>(
            "orders",
            Codecs::default(),
            Duration::from_secs(300),
            |work, scope| {
                Box::pin(async move {
                    sqlx::query("INSERT INTO business VALUES($1)")
                        .bind(work.value)
                        .execute(scope.connection())
                        .await
                        .unwrap();
                    if work.reject {
                        return Err(HandlerFailure::Reject);
                    }
                    Ok(())
                })
            },
        )
        .unwrap();
    let mut listener = worker.into_exclusive_inbox("a", "orders").unwrap();
    for (value, reject, expected) in [
        (1, true, JobStatus::Dead),
        (2, false, JobStatus::Completed),
        (3, false, JobStatus::Completed),
    ] {
        let envelope = Envelope::encode(&Work { value, reject })
            .unwrap()
            .with_header("deduplication-id".into(), "same-logical-key".into())
            .unwrap();
        let now = Utc::now();
        let mut scope = store.begin().await.unwrap();
        let id = scope
            .stage_received(
                "fixture",
                "a",
                &envelope,
                &[Delivery::new(EXCLUSIVE, "orders", now)],
            )
            .await
            .unwrap()[0];
        scope.commit(now).await.unwrap();
        assert!(listener.run_once().await.unwrap());
        let result = store.inspect("a", id).await.unwrap().unwrap();
        assert_eq!((result.status, result.attempts), (expected, 1));
    }
    assert!(!listener.run_once().await.unwrap());
    let effects: Vec<i32> = sqlx::query_scalar("SELECT value FROM business")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(effects, [2]);
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn exclusive_listener_recovers_its_own_dormant_inbox_only_when_accepting(pool: PgPool) {
    sqlx::query("CREATE TABLE business(value integer PRIMARY KEY,tenant text NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    let store = Store::new(pool.clone());
    let now = Utc::now();
    let rejected = stage(&store, "a", EXCLUSIVE, "orders", now, 1, true).await;
    let healthy = stage(&store, "a", EXCLUSIVE, "orders", now, 2, false).await;
    let other_tenant = stage(&store, "b", EXCLUSIVE, "orders", now, 3, false).await;
    let other_endpoint = stage(&store, "a", EXCLUSIVE, "shipping", now, 4, false).await;
    let scheduled = stage(
        &store,
        "a",
        EXCLUSIVE,
        "orders",
        now + TimeDelta::hours(1),
        5,
        false,
    )
    .await;
    let ordinary = stage(&store, "a", LOCAL, "orders", now, 6, false).await;
    let abandoned = stage(&store, "a", EXCLUSIVE, "orders", now, 7, false).await;
    let former_owner = Uuid::new_v4();
    sqlx::query(
        "UPDATE raddle_jobs SET status='active',owner=$2,generation=1,attempts=1,
             lease_until=clock_timestamp()-interval '1 second' WHERE id=$1",
    )
    .bind(abandoned)
    .bind(former_owner)
    .execute(&pool)
    .await
    .unwrap();
    let exclusive = [rejected, healthy, other_tenant, other_endpoint, scheduled];
    let dormant = ("ready".to_owned(), 0, 0, None);

    let general = worker(&store, &["orders", "shipping"]);
    assert_eq!(general.run_once(10).await.unwrap(), 1);
    assert_eq!(general.run_once(10).await.unwrap(), 0);
    assert_eq!(jobs(&pool, &[ordinary]).await[0].0, "completed");
    assert!(matches!(
        store.claim(EXCLUSIVE, 10, WAIT, now).await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        store.claim_for(EXCLUSIVE, "orders", 10, WAIT, now).await,
        Err(Error::Invalid(_))
    ));
    assert!(
        store
            .claim_policy_for("orders", 10, WAIT, now)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(jobs(&pool, &exclusive).await, vec![dormant.clone(); 5]);

    let mut orders = worker(&store, &["orders", "shipping"])
        .into_exclusive_inbox("a", "orders")
        .unwrap();
    orders.set_accepting(false);
    assert!(!orders.run_once().await.unwrap());
    assert_eq!(jobs(&pool, &exclusive).await, vec![dormant.clone(); 5]);

    orders.set_accepting(true);
    assert!(orders.run_once().await.unwrap());
    assert!(orders.run_once().await.unwrap());
    assert!(!orders.run_once().await.unwrap());
    assert_eq!(
        jobs(&pool, &[abandoned]).await,
        [("active".into(), 1, 1, Some(former_owner))]
    );
    assert_eq!(
        jobs(&pool, &exclusive).await,
        vec![
            ("dead".into(), 1, 1, None),
            ("completed".into(), 1, 1, None),
            dormant.clone(),
            dormant.clone(),
            dormant,
        ]
    );
    let mut shipping = worker(&store, &["shipping"])
        .into_exclusive_inbox("a", "shipping")
        .unwrap();
    assert!(shipping.run_once().await.unwrap());
    let mut neighbor = worker(&store, &["orders"])
        .into_exclusive_inbox("b", "orders")
        .unwrap();
    assert!(neighbor.run_once().await.unwrap());
    let seen: Vec<(i32, String)> =
        sqlx::query_as("SELECT value,tenant FROM business ORDER BY value")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        seen,
        vec![
            (2, "a".into()),
            (3, "b".into()),
            (4, "a".into()),
            (6, "a".into())
        ]
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn competing_exclusive_listener_waits_for_the_owning_handler_to_finish(pool: PgPool) {
    sqlx::query("CREATE TABLE business(value integer PRIMARY KEY,tenant text NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    let peer = PgPoolOptions::new()
        .max_connections(1)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let store = Store::new(pool.clone());
    let peer_store = Store::new(peer.clone());
    let now = Utc::now();
    let first = stage(&store, "a", EXCLUSIVE, "orders", now, 1, false).await;
    let second = stage(&store, "a", EXCLUSIVE, "orders", now, 2, false).await;
    let entered = Arc::new(Notify::new());
    let finish = Arc::new(Notify::new());
    let mut owner = Worker::new(store.clone(), RetryPolicy::default());
    owner
        .handle::<Work, _>("orders", Codecs::default(), {
            let entered = entered.clone();
            let finish = finish.clone();
            move |work, scope| {
                let entered = entered.clone();
                let finish = finish.clone();
                Box::pin(async move {
                    sqlx::query("INSERT INTO business VALUES($1,'a')")
                        .bind(work.value)
                        .execute(scope.connection())
                        .await
                        .unwrap();
                    entered.notify_one();
                    finish.notified().await;
                    Ok(())
                })
            }
        })
        .unwrap();
    let mut owner = owner.into_exclusive_inbox("a", "orders").unwrap();
    let mut contender = worker(&peer_store, &["orders"])
        .into_exclusive_inbox("a", "orders")
        .unwrap();
    let owner_task = tokio::spawn(async move { owner.run_once().await });
    tokio::time::timeout(WAIT, entered.notified())
        .await
        .unwrap();
    assert!(!contender.run_once().await.unwrap());
    let during = jobs(&peer, &[first, second]).await;
    assert_eq!(
        (during[0].0.as_str(), during[0].1, during[0].2),
        ("active", 1, 1)
    );
    assert!(during[0].3.is_some());
    assert_eq!(during[1], ("ready".into(), 0, 0, None));
    finish.notify_one();
    assert!(owner_task.await.unwrap().unwrap());
    assert!(contender.run_once().await.unwrap());
    assert_eq!(
        jobs(&peer, &[first, second]).await,
        vec![("completed".into(), 1, 1, None); 2]
    );
    peer.close().await;
}
