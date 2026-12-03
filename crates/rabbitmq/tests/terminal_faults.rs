//! Ordinary PostgreSQL worker, durable outbox, and RabbitMQ fault delivery.
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use chrono::Utc;
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_policies::{AttemptCounters, ExceptionNode, FailureDisposition, Fault};
use raddle_postgres::{
    AUTO_PUBLISHED, Delivery, DeliveryKind, Error, FaultFailure, HandlerFailure, HandlerFault,
    JobStatus, OutboxWorker, RetryPolicy, Store, Worker,
};
use raddle_rabbitmq::{Connection, Queue, Route, Topology};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use uuid::Uuid;

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
struct Order(u32);

impl WireMessage for Order {
    const NAME: &'static str = "raddle.fault.fixture-order";
    const VERSION: u32 = 1;
}

#[derive(Debug, thiserror::Error)]
#[error("private handler diagnostic")]
struct RefusedOrder;

async fn stage(store: &Store, tenant: &str, envelope: &Envelope) -> Uuid {
    let now = Utc::now();
    let mut scope = store.begin().await.unwrap();
    let id = scope
        .stage(
            "verified-source",
            tenant,
            envelope,
            &[Delivery::new(DeliveryKind::Local, "orders", now)],
        )
        .await
        .unwrap()[0];
    scope.commit(now).await.unwrap();
    id
}

#[tokio::test]
#[ignore = "requires fresh PostgreSQL DATABASE_URL and RADDLE_RABBITMQ_TEST_URI"]
async fn terminal_fault_survives_postgres_outbox_and_rabbitmq_delivery() {
    let pool = PgPool::connect(&std::env::var("DATABASE_URL").unwrap())
        .await
        .unwrap();
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    let broker = Connection::connect(&std::env::var("RADDLE_RABBITMQ_TEST_URI").unwrap())
        .await
        .unwrap();
    let queue = format!("raddle-terminal-fault-{}", Uuid::new_v4());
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

    sqlx::raw_sql(
        "CREATE TABLE attempted_orders (tenant text NOT NULL, value integer NOT NULL);
         ALTER TABLE raddle_jobs ADD CONSTRAINT fixture_fault_admission
         CHECK (tenant <> 'tenant-refused' OR destination <> 'faults');",
    )
    .execute(&pool)
    .await
    .unwrap();
    let root = Envelope::encode(&Order(1))
        .unwrap()
        .correlated(Uuid::from_u128(3), Uuid::from_u128(4))
        .unwrap()
        .with_header("tenant".into(), "forged".into())
        .unwrap()
        .with_header("authorization".into(), "private test input".into())
        .unwrap();
    let refused = Envelope::encode(&Order(2)).unwrap();
    let retry = Envelope::encode(&Order(3)).unwrap();
    let healthy = Envelope::encode(&Order(4)).unwrap();
    let legacy_fault = Fault::<Order>::from_envelope(
        &root,
        AttemptCounters::default(),
        Utc::now().timestamp_millis(),
        "verified-source".into(),
        Some("tenant-a".into()),
        FailureDisposition::DeadLetter,
        ExceptionNode {
            summary: "prior fault".into(),
            cause: None,
        },
    )
    .unwrap();
    let legacy_envelope = Envelope::encode(&legacy_fault).unwrap();
    assert!(!legacy_envelope.headers().contains_key(AUTO_PUBLISHED));
    let root_id = stage(&store, "tenant-a", &root).await;
    let refused_id = stage(&store, "tenant-refused", &refused).await;
    let retry_id = stage(&store, "tenant-a", &retry).await;
    let healthy_id = stage(&store, "tenant-a", &healthy).await;
    let legacy_id = stage(&store, "tenant-a", &legacy_envelope).await;

    let policy = RetryPolicy::try_new(
        Duration::from_secs(30),
        Duration::from_secs(30),
        Duration::from_secs(5),
    )
    .unwrap();
    let mut worker = Worker::new(store.clone(), policy);
    worker
        .handle_with_faults::<Order, RefusedOrder, _>(
            "orders",
            Codecs::default(),
            "faults",
            |message, scope| {
                Box::pin(async move {
                    let tenant = scope.tenant().unwrap().to_owned();
                    sqlx::query("INSERT INTO attempted_orders VALUES ($1, $2)")
                        .bind(tenant)
                        .bind(message.0 as i32)
                        .execute(scope.connection())
                        .await
                        .unwrap();
                    match message.0 {
                        3 => Err(FaultFailure::retry(RefusedOrder)),
                        4 => Ok(()),
                        _ => Err(FaultFailure::reject(RefusedOrder)),
                    }
                })
            },
        )
        .unwrap();
    assert!(
        worker
            .handle_with_faults::<HandlerFault, RefusedOrder, _>(
                "faults",
                Codecs::default(),
                "faults",
                |_, _| Box::pin(async { Ok(()) })
            )
            .is_err()
    );
    assert!(matches!(
        worker.handle_with_faults::<Fault<Order>, RefusedOrder, _>(
            "orders",
            Codecs::default(),
            "faults",
            |_, _| Box::pin(async { Err(FaultFailure::reject(RefusedOrder)) })
        ),
        Err(Error::Invalid("recursive fault notification"))
    ));
    let legacy_executed = Arc::new(AtomicBool::new(false));
    worker
        .handle::<Fault<Order>, _>("orders", Codecs::default(), {
            let executed = Arc::clone(&legacy_executed);
            move |fault, _| {
                assert_eq!(fault.message, Order(1));
                executed.store(true, Ordering::Relaxed);
                Box::pin(async { Err(HandlerFailure::Reject) })
            }
        })
        .unwrap();
    assert_eq!(worker.run_once(8).await.unwrap(), 5);
    assert!(legacy_executed.load(Ordering::Relaxed));
    for (tenant, id, status) in [
        ("tenant-a", root_id, JobStatus::Dead),
        ("tenant-refused", refused_id, JobStatus::Dead),
        ("tenant-a", retry_id, JobStatus::Ready),
        ("tenant-a", healthy_id, JobStatus::Completed),
        ("tenant-a", legacy_id, JobStatus::Dead),
    ] {
        let job = store.inspect(tenant, id).await.unwrap().unwrap();
        assert_eq!((job.status, job.attempts), (status, 1));
    }
    let effects: Vec<(String, i32)> = sqlx::query_as("SELECT tenant, value FROM attempted_orders")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(effects, [("tenant-a".into(), 4)]);

    let (fault_id, bytes): (Uuid, Vec<u8>) = sqlx::query_as(
        "SELECT id, envelope FROM raddle_jobs
         WHERE kind='remote' AND destination='faults' AND tenant='tenant-a' AND status='ready'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM raddle_jobs WHERE kind='remote'")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 1);

    let outbox = OutboxWorker::new(store.clone(), publisher, policy);
    assert_eq!(outbox.run_once_for("faults", 8).await.unwrap(), 1);
    assert_eq!(
        store
            .inspect("tenant-a", fault_id)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Completed
    );
    let mut held = receiver
        .receive(Duration::from_secs(5))
        .await
        .unwrap()
        .unwrap();
    let received = held.decode().unwrap();
    assert_eq!(received.to_vec().unwrap(), bytes);
    assert_eq!(
        received.headers().get(AUTO_PUBLISHED).map(String::as_str),
        Some("true")
    );
    assert_eq!(received.correlation_id(), root.correlation_id());
    assert_eq!(received.causation_id(), Some(root.id()));
    let fault = received.decode::<HandlerFault>().unwrap();
    assert_eq!(fault.message.as_u64(), Some(1));
    assert_eq!(fault.error_type, std::any::type_name::<RefusedOrder>());
    assert_eq!(fault.original_id, root.id());
    assert_eq!(
        (fault.original_contract.as_str(), fault.original_version),
        (Order::NAME, Order::VERSION)
    );
    assert_eq!(fault.attempts, 1);
    assert_eq!(
        (fault.tenant.as_str(), fault.source.as_str()),
        ("tenant-a", "verified-source")
    );
    assert!(!String::from_utf8(bytes).unwrap().contains("private"));
    held.complete().await.unwrap();
    assert!(
        receiver
            .receive(Duration::from_millis(250))
            .await
            .unwrap()
            .is_none()
    );
    receiver.close().await.unwrap();
    outbox.into_transport().close().await.unwrap();
    broker.close().await.unwrap();
    pool.close().await;
}
