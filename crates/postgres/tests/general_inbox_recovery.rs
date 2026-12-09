//! Per-store dormant recovery checks and caller-driven dispatch.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use raddle::grouping::{Dispatch, GroupId};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_postgres::grouping::{Grouping, Mode};
use raddle_postgres::{Delivery, DeliveryKind, InboxRecoveryCount, RetryPolicy, Store, Worker};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{PgPool, postgres::PgPoolOptions};

const TENANT: &str = "shop";

#[derive(Serialize, Deserialize)]
struct Order(i32);

impl WireMessage for Order {
    const NAME: &'static str = "fixture.inbox-operation";
    const VERSION: u32 = 1;
}

fn worker(store: &Store, endpoints: &[&str], handler: &'static str) -> Worker {
    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    for &endpoint in endpoints {
        let destination = endpoint.to_owned();
        worker
            .handle::<Order, _>(endpoint, Codecs::default(), move |order, scope| {
                let destination = destination.clone();
                Box::pin(async move {
                    sqlx::query("INSERT INTO business VALUES($1,$2,$3)")
                        .bind(destination)
                        .bind(order.0)
                        .bind(handler)
                        .execute(scope.connection())
                        .await
                        .unwrap();
                    Ok(())
                })
            })
            .unwrap();
    }
    worker
}

async fn snapshot(pool: &PgPool) -> Vec<Value> {
    sqlx::query_scalar("SELECT to_jsonb(j) FROM raddle_jobs j ORDER BY sequence")
        .fetch_all(pool)
        .await
        .unwrap()
}

async fn effects(pool: &PgPool) -> Vec<(i32, String, String)> {
    sqlx::query_as("SELECT value,destination,handler FROM business ORDER BY value")
        .fetch_all(pool)
        .await
        .unwrap()
}

fn count(destination: &str, kind: DeliveryKind, count: i64) -> InboxRecoveryCount {
    InboxRecoveryCount {
        destination: destination.into(),
        kind,
        count,
    }
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn full_dormant_counts_plan_only_registered_ordinary_recovery(pool: PgPool) {
    sqlx::query("CREATE TABLE business(destination text, value integer PRIMARY KEY, handler text)")
        .execute(&pool)
        .await
        .unwrap();
    let peer = PgPoolOptions::new()
        .max_connections(4)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let store = Store::new(pool.clone());
    let listener_store = Store::new(peer.clone());
    let general = worker(
        &store,
        &[
            "orders", "shipping", "private", "owned", "grouped", "pinned",
        ],
        "general",
    );
    let mut exclusive = worker(&listener_store, &["private"], "listener")
        .into_exclusive_inbox(TENANT, "private")
        .unwrap();
    let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&pool)
        .await
        .unwrap();
    let mut staging = store.begin().await.unwrap();
    for (value, destination, kind, due) in [
        (1, "orders", DeliveryKind::Local, now),
        (2, "orders", DeliveryKind::Local, now),
        (3, "orders", DeliveryKind::Local, now),
        (4, "shipping", DeliveryKind::Local, now),
        (5, "private", DeliveryKind::ExclusiveInbox, now),
        (6, "private", DeliveryKind::ExclusiveInbox, now),
        (7, "unregistered", DeliveryKind::Local, now),
        (8, "orders", DeliveryKind::Local, now + TimeDelta::hours(1)),
        (9, "orders", DeliveryKind::Remote, now),
        (10, "shipping", DeliveryKind::Local, now),
        (12, "pinned", DeliveryKind::LeaderPinnedInbox, now),
    ] {
        staging
            .stage(
                "fixture",
                TENANT,
                &Envelope::encode(&Order(value)).unwrap(),
                &[Delivery::new(kind, destination, due)],
            )
            .await
            .unwrap();
    }
    staging.commit(now).await.unwrap();

    let grouping = Grouping::new("grouped-orders", 1, Mode::Direct).unwrap();
    let original = Envelope::encode(&Order(13)).unwrap();
    let grouped = original
        .clone()
        .with_dispatch(Dispatch::resolved(Some(GroupId::new("order")), None))
        .unwrap();
    let delivery = Delivery::new(DeliveryKind::Local, "grouped", now);
    let mut staging = store.begin().await.unwrap();
    staging
        .stage_grouped(
            "fixture",
            &original,
            &[],
            grouping
                .prepare(TENANT, &grouped, &delivery, false)
                .unwrap(),
        )
        .await
        .unwrap();
    staging.commit(now).await.unwrap();

    // Use the normal claim path to put another row into abandoned Active
    // custody. Its real deadline expires without any database timestamp edits.
    let mut staging = store.begin().await.unwrap();
    let owned = staging
        .stage(
            "fixture",
            TENANT,
            &Envelope::encode(&Order(11)).unwrap(),
            &[Delivery::new(DeliveryKind::Local, "owned", now)],
        )
        .await
        .unwrap()[0];
    staging.commit(now).await.unwrap();
    let owner_clock: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&peer)
        .await
        .unwrap();
    let owned_claims = listener_store
        .claim_for(
            DeliveryKind::Local,
            "owned",
            1,
            Duration::from_millis(1),
            owner_clock,
        )
        .await
        .unwrap();
    assert_eq!(owned_claims[0].id(), owned);
    sqlx::query("SELECT pg_sleep(0.01)")
        .execute(&peer)
        .await
        .unwrap();
    let observed_expired: bool =
        sqlx::query_scalar("SELECT lease_until<=clock_timestamp() FROM raddle_jobs WHERE id=$1")
            .bind(owned)
            .fetch_one(&peer)
            .await
            .unwrap();
    assert!(observed_expired);

    let mut owner = peer.begin().await.unwrap();
    sqlx::query("SELECT id FROM raddle_jobs WHERE destination='orders' ORDER BY sequence LIMIT 1 FOR UPDATE")
        .execute(&mut *owner)
        .await
        .unwrap();
    let before = snapshot(&peer).await;
    let plan = general.plan_inbox_recovery().await.unwrap();
    assert_eq!(
        plan.counts(),
        [
            count("orders", DeliveryKind::Local, 3),
            count("pinned", DeliveryKind::LeaderPinnedInbox, 1),
            count("private", DeliveryKind::ExclusiveInbox, 2),
            count("shipping", DeliveryKind::Local, 2),
            count("unregistered", DeliveryKind::Local, 1),
        ]
    );
    assert_eq!(
        plan.commands()
            .map(|entry| (entry.destination.as_str(), entry.count))
            .collect::<Vec<_>>(),
        [("orders", 3), ("shipping", 2)]
    );
    assert_eq!(snapshot(&peer).await, before);
    assert!(effects(&peer).await.is_empty());
    assert_eq!(plan.dispatch(1).await.unwrap(), 2);
    assert_eq!(
        effects(&peer).await,
        [
            (2, "orders".into(), "general".into()),
            (4, "shipping".into(), "general".into())
        ]
    );
    let after = snapshot(&peer).await;
    assert_eq!(before.len(), after.len());
    for (index, (before, after)) in before.iter().zip(&after).enumerate() {
        if index != 1 && index != 3 {
            assert_eq!(
                before, after,
                "untargeted job changed at sequence index {index}"
            );
        }
    }
    println!(
        "read-only counts include listener custody; page size 1 dispatched only orders and shipping, past a locked row"
    );
    owner.rollback().await.unwrap();

    // The next plans keep the same exclusions. The separate listener claims
    // its own work via the existing handler path, on an independent pool.
    assert_eq!(
        general
            .plan_inbox_recovery()
            .await
            .unwrap()
            .dispatch(1)
            .await
            .unwrap(),
        2
    );
    assert!(exclusive.run_once().await.unwrap());
    assert_eq!(
        general
            .plan_inbox_recovery()
            .await
            .unwrap()
            .dispatch(1)
            .await
            .unwrap(),
        1
    );
    let remaining = general.plan_inbox_recovery().await.unwrap();
    assert_eq!(
        remaining.counts(),
        [
            count("pinned", DeliveryKind::LeaderPinnedInbox, 1),
            count("private", DeliveryKind::ExclusiveInbox, 1),
            count("unregistered", DeliveryKind::Local, 1),
        ]
    );
    assert_eq!(remaining.commands().len(), 0);
    assert_eq!(remaining.dispatch(1).await.unwrap(), 0);
    assert!(exclusive.run_once().await.unwrap());
    assert!(!exclusive.run_once().await.unwrap());
    assert_eq!(
        effects(&peer).await,
        [
            (1, "orders".into(), "general".into()),
            (2, "orders".into(), "general".into()),
            (3, "orders".into(), "general".into()),
            (4, "shipping".into(), "general".into()),
            (5, "private".into(), "listener".into()),
            (6, "private".into(), "listener".into()),
            (10, "shipping".into(), "general".into()),
        ]
    );
    assert_eq!(
        general.plan_inbox_recovery().await.unwrap().counts(),
        [
            count("pinned", DeliveryKind::LeaderPinnedInbox, 1),
            count("unregistered", DeliveryKind::Local, 1)
        ]
    );
    println!(
        "ordinary pages drained independently; exclusive rows executed only by their listener"
    );
    peer.close().await;
}
