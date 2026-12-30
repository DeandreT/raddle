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
async fn publication_retries_use_the_claim_clock(pool: PgPool) {
    struct Transient;
    impl Transport for Transient {
        async fn publish(&self, _: &str, _: &Envelope) -> Result<(), TransportError> {
            Err(TransportError::Transient)
        }
    }

    // Shadow only the worker pool's unqualified clock in this isolated database.
    sqlx::raw_sql(
        "CREATE SCHEMA skew;
        CREATE FUNCTION skew.clock_timestamp() RETURNS timestamptz LANGUAGE SQL VOLATILE AS
        $$ SELECT pg_catalog.clock_timestamp() - interval '24 hours' $$;",
    )
    .execute(&pool)
    .await
    .unwrap();
    let skew = PgPoolOptions::new()
        .connect_with(
            pool.connect_options()
                .as_ref()
                .clone()
                .options([("search_path", "skew,pg_catalog,public")]),
        )
        .await
        .unwrap();
    let db: chrono::DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&skew)
        .await
        .unwrap();
    assert!(db < Utc::now() - chrono::TimeDelta::hours(23));
    let store = Store::new(skew);
    let delay = Duration::from_secs(300);
    let policy = RetryPolicy::try_new(delay, delay, Duration::from_secs(30)).unwrap();
    let worker = OutboxWorker::new(store.clone(), Transient, policy);
    for exact in [false, true] {
        let message = Envelope::encode(&Order(42)).unwrap();
        let delivery = Delivery::new(DeliveryKind::Remote, QUEUE, db);
        let mut scope = store.begin().await.unwrap();
        let id = scope
            .stage(SOURCE, TENANT, &message, std::slice::from_ref(&delivery))
            .await
            .unwrap()[0];
        scope.commit(Utc::now()).await.unwrap();
        let before = if exact { db } else { Utc::now() };
        if exact {
            let send = || {
                worker.publish_exact_remote(SOURCE, TENANT, &message, &delivery, |job| {
                    assert_eq!(job, id)
                })
            };
            assert_eq!(send().await.unwrap(), Some(JobStatus::Ready));
            assert_eq!(send().await.unwrap(), None);
        } else {
            assert_eq!(worker.run_once_for(QUEUE, 1).await.unwrap(), 1);
            assert_eq!(worker.run_once_for(QUEUE, 1).await.unwrap(), 0);
        }
        let due: chrono::DateTime<Utc> = sqlx::query_scalar(
            "SELECT available_at FROM raddle_jobs WHERE id=$1 AND status='ready' AND attempts=1",
        )
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(due >= before + chrono::TimeDelta::minutes(5) - chrono::TimeDelta::microseconds(1));
        assert!(due < before + chrono::TimeDelta::hours(1));
    }
}

struct LockedSend {
    pool: PgPool,
    id: Uuid,
    deadline: std::time::SystemTime,
    confirmed: bool,
    locked: tokio::sync::mpsc::UnboundedSender<sqlx::Transaction<'static, sqlx::Postgres>>,
}

impl Transport for LockedSend {
    fn supports_confirmed_expiration(&self) -> bool {
        true
    }

    async fn publish(&self, _: &str, _: &Envelope) -> Result<(), TransportError> {
        panic!("expiring publication bypassed its deadline")
    }

    async fn publish_scoped_expiring_confirmed(
        &self,
        destination: &str,
        tenant: &str,
        envelope: &Envelope,
        deadline: std::time::SystemTime,
    ) -> Result<(), TransportError> {
        assert_eq!(
            (destination, tenant, deadline),
            (QUEUE, TENANT, self.deadline)
        );
        let mut tx = self.pool.begin().await.unwrap();
        let message: Uuid = sqlx::query_scalar(
            "SELECT message_id FROM raddle_jobs
            WHERE id=$1 AND status='active' AND generation=1 FOR UPDATE",
        )
        .bind(self.id)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
        assert_eq!(message, envelope.id());
        self.locked.send(tx).unwrap();
        if self.confirmed {
            Ok(())
        } else {
            Err(TransportError::Transient)
        }
    }
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn exact_remote_rechecks_time_and_authority_after_waiting(pool: PgPool) {
    use chrono::{DateTime, TimeDelta};
    use raddle_postgres::Error;

    let store = Store::new(pool.clone());
    let second = Duration::from_secs(1);
    let policy = RetryPolicy::try_new(second, second, second * 30).unwrap();
    for confirmed in [true, false] {
        for change in ["expire", "owner", "generation", "live"] {
            let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
                .fetch_one(&pool)
                .await
                .unwrap();
            let deadline = now + TimeDelta::minutes(5);
            let mut delivery = Delivery::new(DeliveryKind::Remote, QUEUE, now);
            delivery.expires_at = Some(deadline);
            let message = Envelope::encode(&Order(42)).unwrap();
            let mut scope = store.begin().await.unwrap();
            let id = scope
                .stage(SOURCE, TENANT, &message, std::slice::from_ref(&delivery))
                .await
                .unwrap()[0];
            scope.commit(now).await.unwrap();
            let unsupported = OutboxWorker::new(store.clone(), Broker::default(), policy);
            assert!(matches!(
                unsupported
                    .publish_exact_remote(SOURCE, TENANT, &message, &delivery, |_| panic!(
                        "unsupported transport took custody"
                    ))
                    .await,
                Err(Error::Invalid(_))
            ));
            let (locked, mut receiver) = tokio::sync::mpsc::unbounded_channel();
            let outbox = OutboxWorker::new(
                store.clone(),
                LockedSend {
                    pool: pool.clone(),
                    id,
                    deadline: deadline.into(),
                    confirmed,
                    locked,
                },
                policy,
            );
            let send = outbox.publish_exact_remote(SOURCE, TENANT, &message, &delivery, |job| {
                assert_eq!(job, id)
            });
            let release = async {
                let mut tx = receiver.recv().await.unwrap();
                // Only advance the fixture after PostgreSQL reports a real lock
                // wait. A pre-lock clock sample would still authorize this job.
                while !sqlx::query_scalar::<_, bool>(
                    "SELECT EXISTS(
                    SELECT 1 FROM pg_stat_activity WHERE datname=current_database()
                    AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))",
                )
                .fetch_one(&mut *tx)
                .await
                .unwrap()
                {
                    sqlx::query("SELECT pg_stat_clear_snapshot()")
                        .execute(&mut *tx)
                        .await
                        .unwrap();
                    tokio::task::yield_now().await;
                }
                let released: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
                    .fetch_one(&mut *tx)
                    .await
                    .unwrap();
                sqlx::query(
                    "UPDATE raddle_jobs SET
                    lease_until=CASE WHEN $2='expire' THEN $3 ELSE lease_until END,
                    owner=CASE WHEN $2='owner' THEN $4 ELSE owner END,
                    generation=generation+CASE WHEN $2='generation' THEN 1 ELSE 0 END
                    WHERE id=$1",
                )
                .bind(id)
                .bind(change)
                .bind(released)
                .bind(Uuid::new_v4())
                .execute(&mut *tx)
                .await
                .unwrap();
                let before: serde_json::Value =
                    sqlx::query_scalar("SELECT to_jsonb(j) FROM raddle_jobs j WHERE id=$1")
                        .bind(id)
                        .fetch_one(&mut *tx)
                        .await
                        .unwrap();
                tx.commit().await.unwrap();
                (released, before)
            };
            let (result, (released, before)) =
                tokio::time::timeout(second * 15, async { tokio::join!(send, release) })
                    .await
                    .unwrap();
            if change != "live" {
                assert!(matches!(result, Err(Error::StaleClaim)));
                let after: serde_json::Value =
                    sqlx::query_scalar("SELECT to_jsonb(j) FROM raddle_jobs j WHERE id=$1")
                        .bind(id)
                        .fetch_one(&pool)
                        .await
                        .unwrap();
                assert_eq!(before, after);
            } else {
                let (status, floor) = if confirmed {
                    (JobStatus::Completed, released)
                } else {
                    (JobStatus::Ready, released + TimeDelta::seconds(1))
                };
                assert_eq!(result.unwrap(), Some(status));
                let job = store.inspect(TENANT, id).await.unwrap().unwrap();
                assert_eq!((job.status, job.attempts), (status, 1));
                let actual: DateTime<Utc> = sqlx::query_scalar(
                    "SELECT COALESCE(completed_at,available_at) FROM raddle_jobs WHERE id=$1",
                )
                .bind(id)
                .fetch_one(&pool)
                .await
                .unwrap();
                assert!(actual >= floor);
            }
        }
    }
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn exact_remote_expiry_prevents_start(pool: PgPool) {
    let store = Store::new(pool.clone());
    let now: chrono::DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&pool)
        .await
        .unwrap();
    let mut delivery = Delivery::new(
        DeliveryKind::Remote,
        QUEUE,
        now - chrono::TimeDelta::seconds(2),
    );
    delivery.expires_at = Some(now - chrono::TimeDelta::seconds(1));
    let message = Envelope::encode(&Order(42)).unwrap();
    let mut scope = store.begin().await.unwrap();
    let id = scope
        .stage(SOURCE, TENANT, &message, std::slice::from_ref(&delivery))
        .await
        .unwrap()[0];
    scope.commit(now).await.unwrap();
    let (locked, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    let outbox = OutboxWorker::new(
        store.clone(),
        LockedSend {
            pool,
            id,
            deadline: delivery.expires_at.unwrap().into(),
            confirmed: true,
            locked,
        },
        RetryPolicy::default(),
    );
    assert_eq!(
        outbox
            .publish_exact_remote(SOURCE, TENANT, &message, &delivery, |_| panic!(
                "expired claim"
            ))
            .await
            .unwrap(),
        None
    );
    assert!(receiver.try_recv().is_err());
    let job = store.inspect(TENANT, id).await.unwrap().unwrap();
    assert_eq!((job.status, job.attempts), (JobStatus::Dead, 0));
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
