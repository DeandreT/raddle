//! Generic one-off bookings through the public PostgreSQL scope, store and worker.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_postgres::{
    Delivery, DeliveryKind, Error, FailureDisposition, JobStatus, RetryPolicy, ScheduleChange,
    ScheduleChangeResult, ScheduledMessageCount, ScheduledMessageQuery, Store, Worker,
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
struct Order(u32);

impl WireMessage for Order {
    const NAME: &'static str = "test.order";
    const VERSION: u32 = 1;
}

#[derive(Serialize, Deserialize)]
struct Receipt;

impl WireMessage for Receipt {
    const NAME: &'static str = "test.receipt";
    const VERSION: u32 = 1;
}

#[path = "scheduled_messages/groups.rs"]
mod groups;

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn populated_predecessor_adds_only_the_booking_migration(pool: PgPool) {
    const BOOKING: i64 = 20261203130500;
    const JOURNAL: &str = "SELECT version,success,checksum FROM _sqlx_migrations ORDER BY version";
    let migrations = sqlx::migrate!("./migrations");
    let booking = migrations
        .iter()
        .find(|migration| migration.version == BOOKING)
        .unwrap();
    let mut predecessor = sqlx::migrate!("./migrations");
    predecessor
        .migrations
        .to_mut()
        .retain(|migration| migration.version != BOOKING);
    predecessor.run(&pool).await.unwrap();
    let installed: Vec<(i64, bool, Vec<u8>)> =
        sqlx::query_as(JOURNAL).fetch_all(&pool).await.unwrap();
    assert!(installed.iter().any(|entry| entry.0 > BOOKING));
    let id = Uuid::new_v4();
    let due = Utc::now() + TimeDelta::hours(1);
    let envelope = Envelope::encode(&Order(27)).unwrap();
    let bytes = envelope.to_vec().unwrap();
    sqlx::query(
        "INSERT INTO raddle_jobs
           (id,source,tenant,destination,kind,message_id,envelope,fingerprint,available_at,max_attempts)
         VALUES ($1,'fixture','shop','legacy','local',$2,$3,$4,$5,3)",
    )
    .bind(id)
    .bind(envelope.id())
    .bind(&bytes)
    .bind(vec![27_u8; 32])
    .bind(due)
    .execute(&pool)
    .await
    .unwrap();

    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    store.migrate().await.unwrap();
    let mut upgraded: Vec<(i64, bool, Vec<u8>)> =
        sqlx::query_as(JOURNAL).fetch_all(&pool).await.unwrap();
    let added = upgraded
        .iter()
        .position(|entry| entry.0 == BOOKING)
        .unwrap();
    assert_eq!(
        upgraded.remove(added),
        (BOOKING, true, booking.checksum.to_vec())
    );
    assert_eq!(upgraded, installed);
    let (retained, available, contract): (Vec<u8>, DateTime<Utc>, Option<String>) = sqlx::query_as(
        "SELECT envelope,available_at,scheduled_contract FROM raddle_jobs WHERE id=$1",
    )
    .bind(id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(retained, bytes);
    assert_eq!(available.timestamp_micros(), due.timestamp_micros());
    assert!(contract.is_none());
    assert!(
        store
            .summarize_scheduled_messages("shop")
            .await
            .unwrap()
            .is_empty()
    );
}

async fn book(
    store: &Store,
    tenant: &str,
    envelope: &Envelope,
    deliveries: &[Delivery],
) -> Vec<Uuid> {
    let mut scope = store.begin().await.unwrap();
    let ids = scope
        .stage_scheduled("fixture", tenant, envelope, deliveries)
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    ids
}

async fn stage_order(store: &Store, order: u32, delivery: Delivery) -> Uuid {
    let mut scope = store.begin().await.unwrap();
    let env = Envelope::encode(&Order(order)).unwrap();
    let ids = scope
        .stage("fixture", "shop", &env, &[delivery])
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    ids[0]
}

fn local(destination: &str, due: DateTime<Utc>) -> Delivery {
    Delivery::new(DeliveryKind::Local, destination, due)
}

fn count(contract: &str, count: i64) -> ScheduledMessageCount {
    ScheduledMessageCount {
        contract: contract.into(),
        count,
    }
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn summary_and_type_cancel_use_explicit_bookings_and_trusted_tenant(pool: PgPool) {
    let store = Store::new(pool.clone());
    let clock = Utc::now();
    let due = clock + TimeDelta::minutes(10);
    let order = Envelope::encode(&Order(1)).unwrap();
    let receipt = Envelope::encode(&Receipt)
        .unwrap()
        .with_header("message-type".into(), Order::NAME.into())
        .unwrap();
    let nonmatching = book(&store, "shop", &receipt, &[local("orders", due)]).await[0];
    let neighbor = book(&store, "neighbor", &order, &[local("orders", due)]).await[0];
    let matching = book(
        &store,
        "shop",
        &order,
        &[
            local("selected", due + TimeDelta::seconds(1)),
            local("remaining", due + TimeDelta::seconds(2)),
        ],
    )
    .await;
    let ordinary_ready = stage_order(&store, 2, local("orders", clock)).await;
    let ordinary_future = stage_order(&store, 3, local("orders", due)).await;

    let retry = book(
        &store,
        "shop",
        &Envelope::encode(&Order(4)).unwrap(),
        &[local("retry", due)],
    )
    .await[0];
    let retry_at = due + TimeDelta::seconds(1);
    let claims = store
        .claim_for(
            DeliveryKind::Local,
            "retry",
            1,
            Duration::from_secs(30),
            retry_at,
        )
        .await
        .unwrap();
    assert_eq!(claims[0].id(), retry);
    store
        .fail(
            &claims[0],
            FailureDisposition::Retry,
            RetryPolicy::default(),
            "retry",
            retry_at,
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .inspect("shop", retry)
            .await
            .unwrap()
            .unwrap()
            .attempts,
        1
    );

    assert_eq!(
        store.summarize_scheduled_messages("shop").await.unwrap(),
        [count(Order::NAME, 2), count(Receipt::NAME, 1)]
    );
    assert_eq!(
        store
            .summarize_scheduled_messages("neighbor")
            .await
            .unwrap(),
        [count(Order::NAME, 1)]
    );
    assert_eq!(
        store
            .cancel_scheduled_messages_by_type(
                "shop",
                "test.missing",
                1,
                "operator",
                "retire order"
            )
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        store
            .cancel_scheduled_messages_by_type("shop", Order::NAME, 1, "operator", "retire order")
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        store.summarize_scheduled_messages("shop").await.unwrap(),
        [count(Order::NAME, 1), count(Receipt::NAME, 1)]
    );
    assert_eq!(
        store
            .summarize_scheduled_messages("neighbor")
            .await
            .unwrap(),
        [count(Order::NAME, 1)]
    );

    for id in [
        matching[1],
        nonmatching,
        ordinary_ready,
        ordinary_future,
        retry,
    ] {
        assert_eq!(
            store.inspect("shop", id).await.unwrap().unwrap().status,
            JobStatus::Ready
        );
    }
    assert_eq!(
        store
            .inspect("neighbor", neighbor)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Ready
    );
    assert_eq!(
        store
            .inspect("shop", matching[0])
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Discarded
    );
    for id in [matching[0], ordinary_ready, ordinary_future, retry] {
        assert!(
            !store
                .reschedule_scheduled_message("shop", id, due)
                .await
                .unwrap()
        );
    }
    let audit: Vec<(Uuid, String, String)> =
        sqlx::query_as("SELECT job_id,actor,reason FROM raddle_discard_audit")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        audit,
        [(matching[0], "operator".into(), "retire order".into())]
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn an_explicit_booking_can_advance_and_run_on_the_normal_worker(pool: PgPool) {
    let store = Store::new(pool.clone());
    sqlx::query("CREATE TABLE executed_orders(tenant text NOT NULL, number integer NOT NULL, executed_at timestamptz NOT NULL)")
        .execute(&pool).await.unwrap();
    let booked_for = Utc::now() + TimeDelta::minutes(10);
    let original_delivery = [local("orders", booked_for)];
    let original_envelope = Envelope::encode(&Order(15)).unwrap();
    let id = book(&store, "shop", &original_envelope, &original_delivery).await[0];
    let new_due = DateTime::from_timestamp(Utc::now().timestamp() + 6, 0).unwrap();
    let neighbor = book(
        &store,
        "neighbor",
        &Envelope::encode(&Order(16)).unwrap(),
        &[local("orders", new_due)],
    )
    .await[0];
    assert!(
        !store
            .reschedule_scheduled_message("neighbor", id, new_due)
            .await
            .unwrap()
    );
    assert!(
        !store
            .reschedule_scheduled_message("shop", id, Utc::now() - TimeDelta::seconds(1))
            .await
            .unwrap()
    );
    assert!(
        store
            .reschedule_scheduled_message("shop", id, new_due)
            .await
            .unwrap()
    );
    assert_eq!(
        book(&store, "shop", &original_envelope, &original_delivery).await,
        [id]
    );
    for received in [false, true] {
        let mut scope = store.begin().await.unwrap();
        let result = if received {
            scope
                .stage_received("fixture", "shop", &original_envelope, &original_delivery)
                .await
        } else {
            scope
                .stage("fixture", "shop", &original_envelope, &original_delivery)
                .await
        };
        assert!(matches!(result, Err(Error::IdentityConflict)));
        assert!(matches!(
            scope.commit(Utc::now()).await,
            Err(Error::RollbackOnly)
        ));
    }
    assert!(
        store
            .claim_for(
                DeliveryKind::Local,
                "orders",
                2,
                Duration::from_secs(30),
                new_due - TimeDelta::microseconds(1)
            )
            .await
            .unwrap()
            .is_empty()
    );

    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    worker
        .handle::<Order, _>("orders", Codecs::default(), |order, scope| {
            Box::pin(async move {
                let tenant = scope.tenant().unwrap().to_owned();
                sqlx::query("INSERT INTO executed_orders VALUES($1,$2,$3)")
                    .bind(tenant)
                    .bind(order.0 as i32)
                    .bind(Utc::now())
                    .execute(scope.connection())
                    .await
                    .unwrap();
                Ok(())
            })
        })
        .unwrap();
    tokio::time::sleep(
        (new_due - Utc::now()).to_std().unwrap_or_default() + Duration::from_millis(10),
    )
    .await;
    assert_eq!(worker.run_once(2).await.unwrap(), 2);
    assert_eq!(worker.run_once(2).await.unwrap(), 0);
    let executed: Vec<(String, i32, DateTime<Utc>)> =
        sqlx::query_as("SELECT tenant,number,executed_at FROM executed_orders ORDER BY number")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        executed
            .iter()
            .map(|(tenant, number, _)| (tenant.as_str(), *number))
            .collect::<Vec<_>>(),
        [("shop", 15), ("neighbor", 16)]
    );
    assert!(
        executed
            .iter()
            .all(|(_, _, at)| *at >= new_due && *at < booked_for)
    );

    let completed = store.inspect("shop", id).await.unwrap().unwrap();
    assert_eq!(
        (completed.status, completed.attempts, completed.message_id),
        (JobStatus::Completed, 1, original_envelope.id())
    );
    assert_eq!(
        store
            .inspect("neighbor", neighbor)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Completed
    );
    assert!(
        store
            .summarize_scheduled_messages("shop")
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .summarize_scheduled_messages("neighbor")
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        !store
            .reschedule_scheduled_message("shop", id, booked_for)
            .await
            .unwrap()
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn pages_and_cancels_only_matching_booked_custody(pool: PgPool) {
    let store = Store::new(pool.clone());
    let due = DateTime::from_timestamp(Utc::now().timestamp() + 600, 0).unwrap();
    let plain = Envelope::encode(&Order(23)).unwrap();
    // Even an envelope UUID that spells the selected saga ID is not an association.
    let saga = plain.id().to_string();
    let order = Envelope::encode(&Order(24))
        .unwrap()
        .with_header("saga-id".into(), saga.clone())
        .unwrap()
        .with_header("tenant".into(), "forged".into())
        .unwrap();
    let receipt = Envelope::encode(&Receipt)
        .unwrap()
        .with_header("saga-id".into(), saga.clone())
        .unwrap();
    let unrelated = book(&store, "shop", &plain, &[local("unrelated", due)]).await[0];
    let by_type = book(&store, "shop", &receipt, &[local("other-type", due)]).await[0];
    let neighbor = book(&store, "neighbor", &order, &[local("neighbor", due)]).await[0];
    let ids = book(
        &store,
        "shop",
        &order,
        &[
            local("first", due + TimeDelta::seconds(1)),
            local("second", due + TimeDelta::seconds(2)),
            local("remaining", due + TimeDelta::seconds(2)),
        ],
    )
    .await;
    let ordinary = stage_order(&store, 25, local("ordinary-future", due)).await;

    let all = store
        .scheduled_messages("shop", &ScheduledMessageQuery::default())
        .await
        .unwrap();
    assert_eq!(all.total_count, 5);
    assert_eq!(all.items[0].id, unrelated);
    assert!(all.items[0].saga_id.is_none());
    let mut query = ScheduledMessageQuery {
        contract: Some(Order::NAME),
        saga_id: Some(&saga),
        page_size: 2,
        ..ScheduledMessageQuery::default()
    };
    let first = store.scheduled_messages("shop", &query).await.unwrap();
    query.page = 2;
    let second = store.scheduled_messages("shop", &query).await.unwrap();
    assert_eq!((first.total_count, second.total_count), (3, 3));
    assert_eq!(
        first.items.iter().map(|row| row.id).collect::<Vec<_>>(),
        ids[..2]
    );
    assert_eq!(second.items[0].id, ids[2]);
    assert!(
        first
            .items
            .iter()
            .chain(&second.items)
            .all(|row| row.tenant == "shop"
                && row.message_id == order.id()
                && row.saga_id.as_deref() == Some(&saga))
    );

    let wanted = [order.id()];
    let narrow = ScheduledMessageQuery {
        message_ids: &wanted,
        from: Some(due + TimeDelta::seconds(2)),
        through: Some(due + TimeDelta::seconds(2)),
        ..ScheduledMessageQuery::default()
    };
    let subset = store.scheduled_messages("shop", &narrow).await.unwrap();
    assert_eq!(subset.total_count, 2);
    assert_eq!(
        subset.items.iter().map(|row| row.id).collect::<Vec<_>>(),
        ids[1..]
    );

    assert!(
        !store
            .cancel_scheduled_message("neighbor", ids[0], "operator", "foreign")
            .await
            .unwrap()
    );
    assert!(
        !store
            .cancel_scheduled_message("shop", ordinary, "operator", "ordinary")
            .await
            .unwrap()
    );
    assert!(
        store
            .cancel_scheduled_message("shop", ids[0], "operator", "one delivery")
            .await
            .unwrap()
    );
    assert!(
        !store
            .cancel_scheduled_message("shop", ids[0], "operator", "repeat")
            .await
            .unwrap()
    );
    assert_eq!(
        store
            .cancel_scheduled_messages_by_saga("shop", "missing", 1, "operator", "one saga")
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        store
            .cancel_scheduled_messages_by_saga("shop", &saga, 1, "operator", "one saga")
            .await
            .unwrap(),
        1
    );

    let after = store.scheduled_messages("shop", &narrow).await.unwrap();
    assert_eq!(after.items, subset.items);
    assert_eq!(
        store
            .inspect("shop", unrelated)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Ready
    );
    assert_eq!(
        store
            .inspect("neighbor", neighbor)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Ready
    );
    assert_eq!(
        store
            .inspect("shop", by_type)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Discarded
    );
    let audit: Vec<(Uuid, String)> =
        sqlx::query_as("SELECT job_id,reason FROM raddle_discard_audit ORDER BY id")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        audit,
        [
            (ids[0], "one delivery".into()),
            (by_type, "one saga".into())
        ]
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn a_postponed_generic_booking_runs_once_after_the_new_due_time(pool: PgPool) {
    let store = Store::new(pool.clone());
    sqlx::query("CREATE TABLE fired_at(at timestamptz NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    let old_due = DateTime::from_timestamp(Utc::now().timestamp() + 4, 0).unwrap();
    let later = old_due + TimeDelta::seconds(2);
    let envelope = Envelope::encode(&Order(51)).unwrap();
    let id = book(&store, "shop", &envelope, &[local("later", old_due)]).await[0];
    assert!(
        store
            .reschedule_scheduled_message("shop", id, later)
            .await
            .unwrap()
    );
    let page = store
        .scheduled_messages("shop", &ScheduledMessageQuery::default())
        .await
        .unwrap();
    assert_eq!(page.total_count, 1);
    assert_eq!(
        (
            page.items[0].id,
            page.items[0].message_id,
            page.items[0].due
        ),
        (id, envelope.id(), later)
    );
    assert!(
        store
            .claim_for(
                DeliveryKind::Local,
                "later",
                1,
                Duration::from_secs(30),
                old_due
            )
            .await
            .unwrap()
            .is_empty()
    );

    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    worker
        .handle::<Order, _>("later", Codecs::default(), |message, scope| {
            Box::pin(async move {
                assert_eq!(message.0, 51);
                sqlx::query("INSERT INTO fired_at VALUES($1)")
                    .bind(Utc::now())
                    .execute(scope.connection())
                    .await
                    .unwrap();
                Ok(())
            })
        })
        .unwrap();
    tokio::time::sleep(
        (later - Utc::now()).to_std().unwrap_or_default() + Duration::from_millis(10),
    )
    .await;
    assert_eq!(worker.run_once(2).await.unwrap(), 1);
    assert_eq!(worker.run_once(2).await.unwrap(), 0);
    let fired: Vec<DateTime<Utc>> = sqlx::query_scalar("SELECT at FROM fired_at")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(fired.len(), 1);
    assert!(fired[0] >= later);
    assert!(
        store
            .scheduled_messages("shop", &ScheduledMessageQuery::default())
            .await
            .unwrap()
            .items
            .is_empty()
    );
}
