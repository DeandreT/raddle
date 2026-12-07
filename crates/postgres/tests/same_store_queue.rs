//! Native outbox handoff through the actual store and ordinary workers.
#![allow(clippy::unwrap_used)]

use std::sync::Mutex;
use std::time::Duration;

use chrono::Utc;
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_postgres::{
    Delivery, DeliveryKind, HandlerFailure, JobStatus, OutboxWorker, RetryPolicy, Store, Worker,
};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};
use uuid::Uuid;

const QUEUE: &str = "orders";
const SOURCE: &str = "application";
const TENANT: &str = "tenant";

#[derive(Deserialize, Serialize)]
struct Order(i32);

impl WireMessage for Order {
    const NAME: &'static str = "test.queue-order";
    const VERSION: u32 = 1;
}

#[derive(Default)]
struct Broker(Mutex<Vec<(String, Vec<u8>)>>);

impl Transport for Broker {
    async fn publish(&self, route: &str, envelope: &Envelope) -> Result<(), TransportError> {
        self.0
            .lock()
            .unwrap()
            .push((route.into(), envelope.to_vec().unwrap()));
        Ok(())
    }
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn reopened_outbox_transfers_a_same_store_queue_atomically_and_keeps_remote_routes(
    pool: PgPool,
) {
    let producer_pool = PgPoolOptions::new()
        .connect_with(pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    let producer = Store::new(producer_pool.clone());
    producer.set_capacity(TENANT, 1).await.unwrap();
    let message = Envelope::encode(&Order(42)).unwrap();
    let bytes = message.to_vec().unwrap();
    let broker_message = Envelope::encode(&Order(99))
        .unwrap()
        .with_header("same-store-queue".into(), "true".into())
        .unwrap();
    let now = Utc::now();
    let mut native = Delivery::new(DeliveryKind::SameStoreQueue, QUEUE, now);
    native.expires_at = Some(now + chrono::TimeDelta::minutes(5));
    native.partition_key = Some("group-42".into());
    let mut scope = producer.begin().await.unwrap();
    let outgoing = scope
        .stage(SOURCE, TENANT, &message, std::slice::from_ref(&native))
        .await
        .unwrap()[0];
    let external = scope
        .stage(
            SOURCE,
            "other-tenant",
            &broker_message,
            &[Delivery::new(DeliveryKind::Remote, QUEUE, now)],
        )
        .await
        .unwrap()[0];
    scope.commit(now).await.unwrap();
    producer_pool.close().await;
    drop(producer);

    let store = Store::new(pool.clone());
    let policy = RetryPolicy::try_new(
        Duration::from_millis(10),
        Duration::from_millis(10),
        Duration::from_secs(3),
    )
    .unwrap();
    let outbox = OutboxWorker::new(store.clone(), Broker::default(), policy);
    let mut worker = Worker::new(store.clone(), policy);
    sqlx::raw_sql(
        "CREATE TABLE queue_effects (amount integer NOT NULL);
         CREATE FUNCTION reject_outbox_commit() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN RAISE EXCEPTION 'fixture rejected outbox completion at commit'; END; $$;
         CREATE CONSTRAINT TRIGGER reject_outbox_commit AFTER UPDATE ON raddle_jobs
           DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
           WHEN (NEW.kind='same-store-queue' AND NEW.status='completed')
           EXECUTE FUNCTION reject_outbox_commit();",
    )
    .execute(&pool)
    .await
    .unwrap();
    worker
        .handle::<Order, _>(QUEUE, Codecs::default(), |order, scope| {
            Box::pin(async move {
                sqlx::query("INSERT INTO queue_effects VALUES($1)")
                    .bind(order.0)
                    .execute(scope.connection())
                    .await
                    .map_err(|_| HandlerFailure::Reject)?;
                Ok(())
            })
        })
        .unwrap();
    assert_eq!(
        outbox
            .run_once_for_receipt(TENANT, QUEUE, &[outgoing, external])
            .await
            .unwrap(),
        0
    );
    assert_eq!(worker.run_once(8).await.unwrap(), 0);
    assert_eq!(outbox.run_once_for(QUEUE, 8).await.unwrap(), 2);
    let failed = store.inspect(TENANT, outgoing).await.unwrap().unwrap();
    assert_eq!(failed.status, JobStatus::Ready);
    assert_eq!(failed.attempts, 1);
    assert_eq!(failed.last_error.as_deref(), Some("queue-transfer-failed"));
    assert_eq!(
        store
            .inspect("other-tenant", external)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Completed
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_jobs WHERE kind='local'")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    assert_eq!(worker.run_once(8).await.unwrap(), 0);
    println!("COMMIT-time rejection left the outgoing ready and no receiving custody");

    sqlx::query("DROP TRIGGER reject_outbox_commit ON raddle_jobs")
        .execute(&pool)
        .await
        .unwrap();
    let retry_at: chrono::DateTime<Utc> =
        sqlx::query_scalar("SELECT available_at FROM raddle_jobs WHERE id=$1")
            .bind(outgoing)
            .fetch_one(&pool)
            .await
            .unwrap();
    if let Ok(wait) = (retry_at - Utc::now()).to_std() {
        tokio::time::sleep(wait + Duration::from_millis(1)).await;
    }
    let recovered = outbox
        .run_recovery_pass(8, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(recovered.claimed, 1);
    assert!(!recovered.has_more_work());
    assert_eq!(
        store
            .inspect(TENANT, outgoing)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Completed
    );
    let (incoming, original_id, stored, attempts): (Uuid, Uuid, Vec<u8>, i32) =
        sqlx::query_as("SELECT id,message_id,envelope,attempts FROM raddle_jobs WHERE kind='local' AND tenant=$1 AND source=$2 AND destination=$3 AND status='ready' AND partition_key='group-42' AND expires_at=$4")
            .bind(TENANT).bind(SOURCE).bind(QUEUE).bind(native.expires_at).fetch_one(&pool).await.unwrap();
    assert_eq!(original_id, message.id());
    assert_eq!(stored, bytes);
    assert_eq!(attempts, 0);

    let mut scope = store.begin().await.unwrap();
    assert_eq!(
        scope
            .stage(SOURCE, TENANT, &message, std::slice::from_ref(&native))
            .await
            .unwrap(),
        [outgoing],
    );
    scope.commit(Utc::now()).await.unwrap();
    assert_eq!(worker.run_once(8).await.unwrap(), 1);
    assert_eq!(
        store
            .inspect(TENANT, incoming)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Completed
    );
    assert_eq!(outbox.run_once(8).await.unwrap(), 0);
    let amounts: Vec<i32> = sqlx::query_scalar("SELECT amount FROM queue_effects")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(amounts, [42]);
    assert_eq!(
        outbox.into_transport().0.into_inner().unwrap(),
        [(QUEUE.to_owned(), broker_message.to_vec().unwrap())]
    );
    println!(
        "retry committed exact original bytes to the same-store inbox; only the explicit remote route used Transport"
    );
}
