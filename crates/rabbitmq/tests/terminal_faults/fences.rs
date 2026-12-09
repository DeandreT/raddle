use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use chrono::{DateTime, Utc};
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Codecs, Envelope};
use raddle_postgres::{
    FaultFailure, FaultObservationError, JobStatus, OutboxWorker, RetryPolicy, Store, Worker,
};
use raddle_rabbitmq::{Connection, Publisher, Queue, Route, Topology};
use sqlx::PgPool;
use tokio::sync::Notify;
use uuid::Uuid;

use super::{Order, RefusedOrder, stage_order};

#[tokio::test]
#[ignore = "requires fresh PostgreSQL DATABASE_URL"]
async fn terminal_fault_requires_an_unexpired_lease_after_waiting_for_the_row() {
    let pool = PgPool::connect(&std::env::var("DATABASE_URL").unwrap())
        .await
        .unwrap();
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    let (entered, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    worker
        .handle_with_faults::<Order, RefusedOrder, _>("orders", Codecs::default(), "faults", {
            let (entered, release) = (Arc::clone(&entered), Arc::clone(&release));
            move |_, _| {
                let (entered, release) = (Arc::clone(&entered), Arc::clone(&release));
                Box::pin(async move {
                    entered.notify_one();
                    release.notified().await;
                    Err(FaultFailure::reject(RefusedOrder))
                })
            }
        })
        .unwrap();
    let job = stage_order(
        &store,
        "tenant-a",
        "orders",
        &Envelope::encode(&Order(1)).unwrap(),
    )
    .await;
    let hold_row_past_expiry = async {
        entered.notified().await;
        let mut contender = pool.begin().await.unwrap();
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *contender)
            .await
            .unwrap();
        let lock =
            sqlx::query_scalar::<_, Uuid>("SELECT id FROM raddle_jobs WHERE id=$1 FOR UPDATE")
                .bind(job)
                .fetch_one(&mut *contender);
        let let_handler_rollback = async {
            while !sqlx::query_scalar::<_, bool>("SELECT cardinality(pg_blocking_pids($1)) > 0")
                .bind(pid)
                .fetch_one(&pool)
                .await
                .unwrap()
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            release.notify_one();
        };
        let (held, ()) = tokio::join!(lock, let_handler_rollback);
        assert_eq!(held.unwrap(), job);
        let deadline: DateTime<Utc> = sqlx::query_scalar(
            "UPDATE raddle_jobs SET lease_until=clock_timestamp() + interval '8 seconds'
             WHERE id=$1 RETURNING lease_until",
        )
        .bind(job)
        .fetch_one(&mut *contender)
        .await
        .unwrap();
        // Observe settlement blocked on a live lease before letting it expire.
        loop {
            let (waiting, live): (bool, bool) = sqlx::query_as(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                                WHERE $1 = ANY(pg_blocking_pids(pid))),
                        clock_timestamp() < $2",
            )
            .bind(pid)
            .bind(deadline)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert!(
                live,
                "the new lease elapsed before settlement reached the row"
            );
            if waiting {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        sqlx::query("SELECT pg_sleep_until($1)")
            .bind(deadline)
            .execute(&mut *contender)
            .await
            .unwrap();
        contender.commit().await.unwrap();
    };
    let (claims, ()) = tokio::time::timeout(Duration::from_secs(45), async {
        tokio::join!(worker.run_once(1), hold_row_past_expiry)
    })
    .await
    .unwrap();
    assert_eq!(claims.unwrap(), 1);
    let original = store.inspect("tenant-a", job).await.unwrap().unwrap();
    assert_eq!((original.status, original.attempts), (JobStatus::Active, 1));
    let outgoing: i64 = sqlx::query_scalar("SELECT count(*) FROM raddle_jobs WHERE kind='remote'")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(outgoing, 0);
    pool.close().await;
}

struct ConfirmAndTransfer {
    publisher: Publisher,
    pool: PgPool,
    job: Uuid,
    successor: Uuid,
    transfer_once: AtomicBool,
}

impl Transport for ConfirmAndTransfer {
    async fn publish(&self, _: &str, _: &Envelope) -> Result<(), TransportError> {
        panic!("outbox must supply the persisted tenant");
    }

    async fn publish_scoped(
        &self,
        destination: &str,
        tenant: Option<&str>,
        envelope: &Envelope,
    ) -> Result<(), TransportError> {
        assert_eq!(tenant, Some("tenant-a"));
        self.publisher
            .publish_scoped(destination, tenant, envelope)
            .await?;
        if self.transfer_once.swap(false, Ordering::AcqRel) {
            let changed = sqlx::query(
                "UPDATE raddle_jobs SET owner=$1,generation=generation+1 WHERE id=$2 AND status='active'",
            )
            .bind(self.successor)
            .bind(self.job)
            .execute(&self.pool)
            .await
            .unwrap();
            assert_eq!(changed.rows_affected(), 1);
        }
        Ok(())
    }
}

#[tokio::test]
#[ignore = "requires fresh PostgreSQL DATABASE_URL and RADDLE_RABBITMQ_TEST_URI"]
async fn fault_observation_and_enqueue_respect_separate_ownership_fences() {
    let pool = PgPool::connect(&std::env::var("DATABASE_URL").unwrap())
        .await
        .unwrap();
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    let policy = RetryPolicy::try_new(
        Duration::from_secs(1),
        Duration::from_secs(2),
        Duration::from_secs(10),
    )
    .unwrap();
    let mut worker = Worker::new(store.clone(), policy);
    sqlx::query("CREATE TABLE fixture_attempted(value integer)")
        .execute(&pool)
        .await
        .unwrap();
    let (entered, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    worker
        .handle_with_faults::<Order, RefusedOrder, _>(
            "stale-orders",
            Codecs::default(),
            "faults",
            {
                let (entered, release) = (Arc::clone(&entered), Arc::clone(&release));
                move |order, scope| {
                    let (entered, release) = (Arc::clone(&entered), Arc::clone(&release));
                    Box::pin(async move {
                        sqlx::query("INSERT INTO fixture_attempted VALUES ($1)")
                            .bind(order.0 as i32)
                            .execute(scope.connection())
                            .await
                            .unwrap();
                        entered.notify_one();
                        release.notified().await;
                        Err(FaultFailure::reject(RefusedOrder))
                    })
                }
            },
        )
        .unwrap();
    let stale = Envelope::encode(&Order(1)).unwrap();
    let stale_job = stage_order(&store, "tenant-a", "stale-orders", &stale).await;
    let successor = Uuid::new_v4();
    let take_over = async {
        tokio::time::timeout(Duration::from_secs(8), entered.notified())
            .await
            .unwrap();
        let mut contender = pool.acquire().await.unwrap();
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *contender)
            .await
            .unwrap();
        let claim = sqlx::query(
            "UPDATE raddle_jobs SET owner=$1,generation=generation+1 WHERE id=$2 AND status='active'",
        )
        .bind(successor)
        .bind(stale_job)
        .execute(&mut *contender);
        let wait = async {
            // Release the handler only once the competing writer is queued on
            // its row. Its update must interpose between rollback and settlement.
            loop {
                let blocked: bool =
                    sqlx::query_scalar("SELECT cardinality(pg_blocking_pids($1)) > 0")
                        .bind(pid)
                        .fetch_one(&pool)
                        .await
                        .unwrap();
                if blocked {
                    release.notify_one();
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        let (takeover, ()) =
            tokio::time::timeout(Duration::from_secs(8), async { tokio::join!(claim, wait) })
                .await
                .unwrap();
        assert_eq!(takeover.unwrap().rows_affected(), 1);
    };
    let (attempts, ()) = tokio::join!(worker.run_once(1), take_over);
    assert_eq!(attempts.unwrap(), 1);
    let (owner, status, effects, faults): (Uuid, String, i64, i64) = sqlx::query_as(
        "SELECT owner,status,(SELECT count(*) FROM fixture_attempted),
         (SELECT count(*) FROM raddle_jobs WHERE destination='faults') FROM raddle_jobs WHERE id=$1",
    )
    .bind(stale_job)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        (owner, status.as_str(), effects, faults),
        (successor, "active", 0, 0)
    );

    worker
        .handle_with_faults::<Order, RefusedOrder, _>(
            "orders",
            Codecs::default(),
            "faults",
            |_, _| Box::pin(async { Err(FaultFailure::retry(RefusedOrder)) }),
        )
        .unwrap();
    let original = Envelope::encode(&Order(2)).unwrap();
    let original_job = stage_order(&store, "tenant-a", "orders", &original).await;
    sqlx::query("UPDATE raddle_jobs SET max_attempts=1 WHERE id=$1")
        .bind(original_job)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(worker.run_once(1).await.unwrap(), 1);
    assert_eq!(
        store
            .inspect("tenant-a", original_job)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Dead
    );
    let (fault_job, staged): (Uuid, Vec<u8>) =
        sqlx::query_as("SELECT id,envelope FROM raddle_jobs WHERE destination='faults'")
            .fetch_one(&pool)
            .await
            .unwrap();
    let broker = Connection::connect(&std::env::var("RADDLE_RABBITMQ_TEST_URI").unwrap())
        .await
        .unwrap();
    let queue = format!("raddle-fault-fence-{}", Uuid::new_v4());
    broker
        .declare_topology(
            &Topology::new(
                [],
                [Queue {
                    name: queue.clone(),
                    durable: true,
                }],
                [],
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let mut receiver = broker.receiver(&queue, 1).await.unwrap();
    let publisher = broker
        .publisher([Route {
            alias: "faults".into(),
            exchange: String::new(),
            routing_key: queue,
        }])
        .await
        .unwrap();
    let mut outbox = OutboxWorker::new(
        store.clone(),
        ConfirmAndTransfer {
            publisher,
            pool: pool.clone(),
            job: fault_job,
            successor,
            transfer_once: AtomicBool::new(true),
        },
        policy,
    );
    let mut observed = outbox.track_auto_faults("tenant-a", &original);
    let quiet = Duration::from_millis(100);
    let budget = Duration::from_secs(5);
    assert!(matches!(
        observed.next(quiet).await,
        Err(FaultObservationError::TimedOut)
    ));

    assert_eq!(outbox.run_once_for("faults", 8).await.unwrap(), 1);
    assert_eq!(
        observed.next(budget).await.unwrap().to_vec().unwrap(),
        staged
    );
    let custody = store.inspect("tenant-a", fault_job).await.unwrap().unwrap();
    assert_eq!((custody.status, custody.attempts), (JobStatus::Active, 1));
    let owner: Uuid = sqlx::query_scalar("SELECT owner FROM raddle_jobs WHERE id=$1")
        .bind(fault_job)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(owner, successor);
    let mut delivery = receiver.receive(budget).await.unwrap().unwrap();
    assert_eq!(delivery.decode().unwrap().to_vec().unwrap(), staged);
    delivery.complete().await.unwrap();
    assert_eq!(outbox.run_once_for("faults", 8).await.unwrap(), 0);
    assert!(receiver.receive(quiet).await.unwrap().is_none());

    sqlx::query("UPDATE raddle_jobs SET lease_until=clock_timestamp() WHERE id=$1")
        .bind(fault_job)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(outbox.run_once_for("faults", 8).await.unwrap(), 1);
    assert_eq!(
        observed.next(budget).await.unwrap().to_vec().unwrap(),
        staged
    );
    let mut redelivery = receiver.receive(budget).await.unwrap().unwrap();
    assert_eq!(redelivery.decode().unwrap().to_vec().unwrap(), staged);
    redelivery.complete().await.unwrap();
    let custody = store.inspect("tenant-a", fault_job).await.unwrap().unwrap();
    assert_eq!(
        (custody.status, custody.attempts),
        (JobStatus::Completed, 2)
    );
    receiver.close().await.unwrap();
    outbox.into_transport().publisher.close().await.unwrap();
    broker.close().await.unwrap();
    pool.close().await;
}
