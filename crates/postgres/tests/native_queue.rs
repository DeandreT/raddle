//! Public native queue transport against a disposable PostgreSQL server.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::{TimeDelta, Utc};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_postgres::native_queue::{NotificationSession, Queue, QueueShards};
use raddle_postgres::{
    Delivery, DeliveryKind, Error, HandlerFailure, OutboxWorker, RetryPolicy, Store, Worker,
};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};

#[derive(Deserialize, Serialize)]
struct Order(i32);

impl WireMessage for Order {
    const NAME: &'static str = "test.native-order";
    const VERSION: u32 = 1;
}

async fn application(pool: &PgPool, schema: &str) -> (PgPool, Store) {
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(
            pool.connect_options()
                .as_ref()
                .clone()
                .options([("search_path", schema)]),
        )
        .await
        .unwrap();
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    (pool, store)
}

async fn ordered_tables(pool: &PgPool, schema: &str) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT table_name::text FROM information_schema.columns
         WHERE table_schema = $1 AND column_name = 'queue_order'
           AND identity_generation = 'ALWAYS' ORDER BY table_name",
    )
    .bind(schema)
    .fetch_all(pool)
    .await
    .unwrap()
}

async fn legacy_snapshot(pool: &PgPool) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT to_jsonb(r)::text AS value FROM old_transport.raddle_native_ready r
         UNION ALL SELECT to_jsonb(s)::text FROM old_transport.raddle_native_scheduled s
         UNION ALL SELECT indexdef FROM pg_indexes WHERE schemaname = 'old_transport'
         ORDER BY value",
    )
    .fetch_all(pool)
    .await
    .unwrap()
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn fresh_ties_follow_identity_without_upgrading_a_populated_legacy_pair(pool: PgPool) {
    let store = Store::new(pool.clone());
    let old = Queue::new("old_transport", "orders").unwrap();
    old.clone()
        .legacy_ordering()
        .provision(&pool)
        .await
        .unwrap();
    let due = Utc::now() + TimeDelta::minutes(1);
    let a = Envelope::encode(&Order(1)).unwrap();
    let b = Envelope::encode(&Order(2)).unwrap();
    old.send(&pool, &a).await.unwrap();
    old.schedule(&pool, &b, due).await.unwrap();
    assert!(ordered_tables(&pool, "old_transport").await.is_empty());
    let before = legacy_snapshot(&pool).await;

    let fresh = Queue::new("fresh_transport", "orders").unwrap();
    fresh.provision(&pool).await.unwrap();
    old.provision(&pool).await.unwrap();
    QueueShards::new("old_transport", "reports", 2)
        .unwrap()
        .provision(&pool)
        .await
        .unwrap();
    assert_eq!(legacy_snapshot(&pool).await, before);
    assert!(ordered_tables(&pool, "old_transport").await.is_empty());
    assert_eq!(
        ordered_tables(&pool, "fresh_transport").await,
        ["raddle_native_ready", "raddle_native_scheduled"]
    );
    let indexes: Vec<String> = sqlx::query_scalar(
        "SELECT indexname::text FROM pg_indexes WHERE schemaname = 'fresh_transport'
         AND indexdef LIKE '%queue_order)' ORDER BY indexname",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        indexes,
        [
            "raddle_native_due_at_order",
            "raddle_native_enqueued_at_order"
        ]
    );
    fresh
        .send_batch(&pool, &[a.clone(), b.clone()])
        .await
        .unwrap();
    fresh.schedule(&pool, &b, due).await.unwrap();
    fresh.schedule(&pool, &a, due).await.unwrap();
    // Reverse physical order so timestamp-only scans cannot rely on insertion order.
    sqlx::raw_sql(
        "CREATE INDEX reverse_ready ON fresh_transport.raddle_native_ready (queue_order DESC);
         CLUSTER fresh_transport.raddle_native_ready USING reverse_ready;
         CREATE INDEX reverse_due ON fresh_transport.raddle_native_scheduled (queue_order DESC);
         CLUSTER fresh_transport.raddle_native_scheduled USING reverse_due;",
    )
    .execute(&pool)
    .await
    .unwrap();
    let reader = Queue::new("fresh_transport", "orders").unwrap();
    let ready = reader
        .poll_buffered(&store, due - TimeDelta::seconds(1), 2)
        .await
        .unwrap();
    assert_eq!(
        ready.iter().map(Envelope::id).collect::<Vec<_>>(),
        [a.id(), b.id()]
    );
    let promoted = reader.poll_buffered(&store, due, 2).await.unwrap();
    assert_eq!(
        promoted.iter().map(Envelope::id).collect::<Vec<_>>(),
        [b.id(), a.id()]
    );
    assert_eq!(old.poll_buffered(&store, due, 2).await.unwrap().len(), 2);
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn repair_orders_only_the_missing_table_until_explicit_upgrade(pool: PgPool) {
    let store = Store::new(pool.clone());
    let queue = Queue::new("repair_transport", "orders").unwrap();
    let legacy = queue.clone().legacy_ordering();
    legacy.provision(&pool).await.unwrap();
    let due = Utc::now();
    let message = Envelope::encode(&Order(3)).unwrap();
    queue.schedule(&pool, &message, due).await.unwrap();
    sqlx::query("DROP TABLE repair_transport.raddle_native_ready")
        .execute(&pool)
        .await
        .unwrap();
    queue.provision(&pool).await.unwrap();
    assert_eq!(
        ordered_tables(&pool, "repair_transport").await,
        ["raddle_native_ready"]
    );
    assert_eq!(
        queue.poll_buffered(&store, due, 1).await.unwrap()[0].id(),
        message.id()
    );
    queue.send(&pool, &message).await.unwrap();
    queue
        .clone()
        .deterministic()
        .provision(&pool)
        .await
        .unwrap();
    legacy.provision(&pool).await.unwrap();
    assert_eq!(
        ordered_tables(&pool, "repair_transport").await,
        ["raddle_native_ready", "raddle_native_scheduled"]
    );
    assert_eq!(
        queue.poll_buffered(&store, due, 1).await.unwrap()[0].id(),
        message.id()
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn provisioning_rebuilds_a_missing_transport_table_without_clearing_surviving_custody(
    pool: PgPool,
) {
    let store = Store::new(pool.clone());
    let queue = Queue::new("rebuild_transport", "orders")
        .unwrap()
        .deterministic();
    let neighbor = Queue::new("rebuild_neighbor", "orders").unwrap();
    queue.provision(&pool).await.unwrap();
    neighbor.provision(&pool).await.unwrap();

    let first = Envelope::encode(&Order(1)).unwrap();
    let second = Envelope::encode(&Order(2)).unwrap();
    let retained = Envelope::encode(&Order(3)).unwrap();
    let now = Utc::now();
    let due = now + TimeDelta::minutes(1);
    queue.schedule(&pool, &first, due).await.unwrap();
    queue.schedule(&pool, &second, due).await.unwrap();
    neighbor.send(&pool, &retained).await.unwrap();
    let mut scope = store.begin().await.unwrap();
    scope
        .stage(
            "app",
            "north",
            &retained,
            &[Delivery::new(DeliveryKind::Remote, "publish", now)],
        )
        .await
        .unwrap();
    scope.commit(now).await.unwrap();

    sqlx::query("DROP TABLE rebuild_transport.raddle_native_ready")
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(
        queue.poll_buffered(&store, due, 8).await,
        Err(Error::Database(_))
    ));
    tokio::try_join!(queue.provision(&pool), queue.provision(&pool)).unwrap();
    assert!(
        queue
            .poll_buffered(&store, now, 8)
            .await
            .unwrap()
            .is_empty()
    );
    let recovered = queue.poll_buffered(&store, due, 8).await.unwrap();
    assert_eq!(
        recovered.iter().map(Envelope::id).collect::<Vec<_>>(),
        [first.id(), second.id()]
    );
    assert_eq!(recovered[0].to_vec().unwrap(), first.to_vec().unwrap());

    queue
        .send_batch(&pool, &[second.clone(), first.clone()])
        .await
        .unwrap();
    assert_eq!(queue.purge(&pool).await.unwrap(), 2);
    assert_eq!(queue.purge(&pool).await.unwrap(), 0);
    assert_eq!(
        neighbor.poll_buffered(&store, due, 8).await.unwrap()[0].id(),
        retained.id()
    );
    let stored: Vec<u8> =
        sqlx::query_scalar("SELECT envelope FROM raddle_jobs WHERE message_id=$1")
            .bind(retained.id())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(stored, retained.to_vec().unwrap());
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn independent_applications_use_native_transport_and_poll_through_notification_loss() {
    let url = std::env::var("DATABASE_URL").unwrap();
    let pool = PgPool::connect(&url).await.unwrap();
    sqlx::raw_sql("CREATE SCHEMA queue_sender; CREATE SCHEMA queue_receiver")
        .execute(&pool)
        .await
        .unwrap();
    let (sender_pool, sender) = application(&pool, "queue_sender").await;
    let (receiver_pool, receiver) = application(&pool, "queue_receiver").await;

    let legacy = Queue::new("transport_one", "orders")
        .unwrap()
        .legacy_ordering();
    let other_schema = Queue::new("transport_two", "orders")
        .unwrap()
        .notify_on_ready();
    let other_queue = Queue::new("transport_one", "reports")
        .unwrap()
        .notify_on_ready();
    legacy.provision(&pool).await.unwrap();
    other_schema.provision(&pool).await.unwrap();
    other_queue.provision(&pool).await.unwrap();
    let due = Utc::now() + TimeDelta::minutes(1);
    let first = Envelope::encode(&Order(7)).unwrap();
    let second = Envelope::encode(&Order(5)).unwrap();
    legacy
        .send_batch(&sender_pool, &[first.clone(), second.clone()])
        .await
        .unwrap();
    legacy.schedule(&sender_pool, &second, due).await.unwrap();
    let queue = legacy.clone().deterministic().notify_on_ready();
    queue.provision(&pool).await.unwrap();
    legacy.provision(&pool).await.unwrap();
    let mut migrated: Vec<_> = queue
        .poll_buffered(&receiver, due - TimeDelta::seconds(1), 16)
        .await
        .unwrap()
        .iter()
        .map(Envelope::id)
        .collect();
    migrated.sort();
    let mut accepted = [first.id(), second.id()];
    accepted.sort();
    assert_eq!(migrated, accepted);
    assert_eq!(
        queue.poll_buffered(&receiver, due, 16).await.unwrap()[0].id(),
        second.id()
    );

    assert!(matches!(
        queue
            .listen("unused", NotificationSession::Multiplexed)
            .await,
        Err(Error::Invalid(_))
    ));
    let separator = if url.contains('?') { '&' } else { '?' };
    let listener_url = format!("{url}{separator}application_name=storage_native_queue_listener");
    let mut wakeup = queue
        .listen(&listener_url, NotificationSession::Dedicated)
        .await
        .unwrap();
    let quiet = Duration::from_millis(100);
    let wait = Duration::from_secs(5);
    other_schema.send(&sender_pool, &first).await.unwrap();
    other_queue.send(&sender_pool, &second).await.unwrap();
    assert!(!wakeup.wait(quiet).await.unwrap());
    assert!(
        queue
            .poll_buffered(&receiver, Utc::now(), 16)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        other_schema
            .poll_buffered(&receiver, Utc::now(), 16)
            .await
            .unwrap()[0]
            .id(),
        first.id()
    );
    assert_eq!(
        other_queue
            .poll_buffered(&receiver, Utc::now(), 16)
            .await
            .unwrap()[0]
            .id(),
        second.id()
    );

    queue
        .send_batch(&sender_pool, &[second.clone(), first.clone()])
        .await
        .unwrap();
    assert!(wakeup.wait(wait).await.unwrap());
    let ready = queue
        .poll_buffered(&receiver, Utc::now(), 16)
        .await
        .unwrap();
    assert_eq!(
        ready.iter().map(Envelope::id).collect::<Vec<_>>(),
        [second.id(), first.id()]
    );
    queue.schedule(&sender_pool, &second, due).await.unwrap();
    queue.schedule(&sender_pool, &first, due).await.unwrap();
    assert!(
        queue
            .poll_buffered(&receiver, due - TimeDelta::seconds(1), 16)
            .await
            .unwrap()
            .is_empty()
    );
    let promoted = queue.poll_buffered(&receiver, due, 16).await.unwrap();
    assert_eq!(
        promoted.iter().map(Envelope::id).collect::<Vec<_>>(),
        [second.id(), first.id()]
    );
    assert!(wakeup.wait(wait).await.unwrap());

    let pid_sql =
        "SELECT pid FROM pg_stat_activity WHERE application_name='storage_native_queue_listener'";
    let pid: i32 = sqlx::query_scalar(pid_sql).fetch_one(&pool).await.unwrap();
    assert!(
        sqlx::query_scalar::<_, bool>("SELECT pg_terminate_backend($1, 5000)")
            .bind(pid)
            .fetch_one(&pool)
            .await
            .unwrap()
    );
    queue.send(&sender_pool, &first).await.unwrap(); // No LISTEN session exists at commit.
    assert!(!matches!(wakeup.wait(wait).await, Ok(true)));
    assert_eq!(
        queue
            .poll_buffered(&receiver, Utc::now(), 16)
            .await
            .unwrap()[0]
            .id(),
        first.id()
    );
    assert!(!wakeup.wait(quiet).await.unwrap()); // Reconnect, resubscribe, then idle.
    let reconnected: i32 = sqlx::query_scalar(pid_sql).fetch_one(&pool).await.unwrap();
    assert_ne!(pid, reconnected);

    let now = Utc::now();
    let mut scope = sender.begin().await.unwrap();
    let work = Envelope::encode(&Order(42))
        .unwrap()
        .with_header("tenant-id".into(), "untrusted".into())
        .unwrap();
    scope
        .stage(
            "app-a",
            "producer",
            &work,
            &[Delivery::new(DeliveryKind::Remote, "orders", now)],
        )
        .await
        .unwrap();
    scope.commit(now).await.unwrap();
    let policy = RetryPolicy::try_new(quiet, quiet, wait).unwrap();
    let outbox = OutboxWorker::new(sender, queue.publisher(sender_pool), policy);
    assert_eq!(outbox.run_once_for("orders", 8).await.unwrap(), 1);
    assert!(wakeup.wait(wait).await.unwrap());
    assert_eq!(
        queue
            .poll_into(
                &receiver,
                "wire-orders",
                "receiver",
                "inbound",
                Utc::now(),
                8
            )
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        queue
            .poll_into(
                &receiver,
                "wire-orders",
                "receiver",
                "inbound",
                Utc::now(),
                8
            )
            .await
            .unwrap(),
        0
    );
    sqlx::query("CREATE TABLE effects (value integer, tenant text)")
        .execute(&receiver_pool)
        .await
        .unwrap();
    let mut worker = Worker::new(receiver, policy);
    worker
        .handle::<Order, _>("inbound", Codecs::default(), |order, scope| {
            Box::pin(async move {
                let tenant = scope.tenant().unwrap().to_owned();
                sqlx::query("INSERT INTO effects VALUES ($1, $2)")
                    .bind(order.0)
                    .bind(tenant)
                    .execute(scope.connection())
                    .await
                    .map_err(|_| HandlerFailure::Reject)?;
                Ok(())
            })
        })
        .unwrap();
    assert_eq!(worker.run_once(8).await.unwrap(), 1);
    let effects: Vec<(i32, String)> = sqlx::query_as("SELECT value, tenant FROM effects")
        .fetch_all(&receiver_pool)
        .await
        .unwrap();
    assert_eq!(effects, [(42, "receiver".into())]);
}
