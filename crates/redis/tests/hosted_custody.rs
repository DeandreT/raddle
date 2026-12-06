//! Redis Streams custody through ordinary Host service registration, with a real PostgreSQL worker.
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_host::{Host, RestartPolicy, ServiceFailure};
use raddle_postgres::{Delivery, DeliveryKind, HandlerFailure, RetryPolicy, Store, Worker};
use raddle_redis::{Broker, Config, Durability, GroupStart, Ownership, Route, Source};
use serde::{Deserialize, Serialize};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use tokio::sync::Notify;
use tokio::time::timeout;
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(10);
const TENANT: &str = "trusted";
const GROUP: &str = "worker";

#[derive(Deserialize, Serialize)]
struct Order(i32);

impl WireMessage for Order {
    const NAME: &'static str = "test.redis-durable-order";
    const VERSION: u32 = 1;
}

fn binding() -> Source {
    Source {
        client: "fixture".into(),
        tenant: TENANT.into(),
        endpoint: "orders".into(),
    }
}

async fn connect(url: &str, stream: &str) -> Broker {
    Broker::connect(
        url,
        Config {
            durability: Durability::FsyncAlways,
            prefetch: 1,
            ..Default::default()
        },
        vec![Route {
            alias: "orders".into(),
            stream: stream.into(),
        }],
    )
    .await
    .unwrap()
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Rollback,
    CommitWithoutAck,
    CommitAndAck,
}

#[tokio::test]
#[ignore = "requires owned Redis Streams and PostgreSQL fixtures"]
async fn host_recovers_a_rolled_back_then_committed_input_before_acknowledging() {
    let url = std::env::var("RADDLE_REDIS_TEST_URL").unwrap();
    let socket = std::env::var("RADDLE_REDIS_TEST_PG_SOCKET").unwrap();
    let pool = PgPoolOptions::new()
        .connect_with(
            PgConnectOptions::new()
                .socket(socket)
                .username(&std::env::var("USER").unwrap())
                .database("postgres"),
        )
        .await
        .unwrap();
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    sqlx::query("CREATE TABLE fixture_effects (tenant text NOT NULL, order_number int NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    worker
        .handle::<Order, _>("orders", Codecs::default(), |Order(value), scope| {
            Box::pin(async move {
                let tenant = scope.tenant().ok_or(HandlerFailure::Reject)?.to_owned();
                sqlx::query("INSERT INTO fixture_effects VALUES ($1,$2)")
                    .bind(tenant)
                    .bind(value)
                    .execute(scope.connection())
                    .await
                    .map_err(|_| HandlerFailure::Retry)?;
                Ok(())
            })
        })
        .unwrap();

    let stream = format!("raddle-redis-hosted-{}", Uuid::new_v4().simple());
    let monitor = connect(&url, &stream).await;
    let reader = monitor
        .receiver(
            "orders",
            GROUP,
            binding(),
            Ownership::Owned,
            GroupStart::Beginning,
        )
        .await
        .unwrap();
    let original = Envelope::encode(&Order(61))
        .unwrap()
        .with_header("tenant-id".into(), "untrusted".into())
        .unwrap();
    let receipt = monitor.send("orders", &original).await.unwrap();
    let delivery = Delivery::new(DeliveryKind::Local, "orders", chrono::Utc::now());
    for phase in [
        Phase::Rollback,
        Phase::CommitWithoutAck,
        Phase::CommitAndAck,
    ] {
        let client = connect(&url, &stream).await;
        let context_store = store.clone();
        let delivery = delivery.clone();
        let entry_id = receipt.id.clone();
        let source_key = format!("redis.{}.{}", binding().client, stream);
        let boundary = Arc::new(Notify::new());
        let proceed = Arc::new(Notify::new());
        let acknowledged = Arc::new(Notify::new());
        let mut host = Host::new(WAIT).unwrap();
        let (began, proceed_ack, completed) = (
            Arc::clone(&boundary),
            Arc::clone(&proceed),
            Arc::clone(&acknowledged),
        );
        host.service("redis-intake", RestartPolicy::NEVER, move |mut context| {
            let (client, store, job) = (client.clone(), context_store.clone(), delivery.clone());
            let (entry_id, source_key) = (entry_id.clone(), source_key.clone());
            let (began, proceed_ack, completed) = (
                Arc::clone(&began), Arc::clone(&proceed_ack), Arc::clone(&completed)
            );
            async move {
                let error = |_| ServiceFailure::Permanent;
                let mut redis = client.receiver("orders", GROUP, binding(), Ownership::External, GroupStart::New)
                    .await.map_err(error)?;
                context.set_ready(true);
                let mut original = loop {
                    tokio::select! {
                        () = context.cancelled() => return Ok(()),
                        received = redis.receive(1, Duration::from_millis(200), Duration::from_millis(90)) => {
                            if let Some(held) = received.map_err(error)?.pop() {
                                break held;
                            }
                        }
                    }
                };
                assert_eq!(original.id(), entry_id);
                let envelope = original.decode().unwrap();
                let mut scope = store.begin().await.unwrap();
                scope.stage_idempotent(&source_key, &original.source().tenant, original.id(), &envelope, &[job])
                    .await.unwrap();
                if phase == Phase::Rollback {
                    scope.mark_rollback_only();
                    assert!(scope.commit(chrono::Utc::now()).await.is_err());
                } else {
                    scope.commit(chrono::Utc::now()).await.unwrap();
                }
                began.notify_one();
                if phase == Phase::CommitAndAck {
                    proceed_ack.notified().await;
                    original.complete().await.map_err(error)?;
                    completed.notify_one();
                }
                context.cancelled().await;
                Ok(())
            }
        }).unwrap();
        let watcher = host.handle();
        let run = tokio::spawn(host.run());
        timeout(WAIT, boundary.notified()).await.unwrap();
        assert!(watcher.snapshot().ready);
        let pending = reader.pending(1).await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].id, receipt.id);
        let jobs: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM raddle_jobs WHERE tenant=$1 AND message_id=$2",
        )
        .bind(TENANT)
        .bind(original.id())
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(jobs, i64::from(phase != Phase::Rollback));
        let effects = worker.run_once(8).await.unwrap();
        assert_eq!(effects, usize::from(phase == Phase::CommitWithoutAck));
        if phase == Phase::CommitAndAck {
            proceed.notify_one();
            timeout(WAIT, acknowledged.notified()).await.unwrap();
            assert!(reader.pending(1).await.unwrap().is_empty());
        }
        watcher.shutdown();
        timeout(WAIT, run).await.unwrap().unwrap().unwrap();
        assert!(!watcher.snapshot().ready);
    }
    let effects: Vec<(String, i32)> =
        sqlx::query_as("SELECT tenant,order_number FROM fixture_effects")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(effects, [(TENANT.into(), 61)]);
    pool.close().await;
    println!(
        "Host registered, drained and reopened the Redis intake; pending original survived rollback and no-ACK commit, then settled after one tenant-scoped job"
    );
}
