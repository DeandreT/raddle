//! Ordinary PostgreSQL worker, durable outbox, and RabbitMQ fault delivery.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::Utc;
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_postgres::{
    AUTO_PUBLISHED, Delivery, DeliveryKind, FaultFailure, FaultHandlerFuture,
    FaultObservationError, HandlerFault, JobStatus, OutboxWorker, RetryPolicy, Scope,
    SendingPolicies, Store, Worker,
};
use raddle_rabbitmq::{Connection, Queue, Route, Topology};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use uuid::Uuid;

#[path = "terminal_faults/fences.rs"]
mod fences;

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
struct Order(u32);

impl WireMessage for Order {
    const NAME: &'static str = "fixture.order";
    const VERSION: u32 = 1;
}

#[derive(Debug, thiserror::Error)]
#[error("private handler diagnostic")]
struct RefusedOrder;

async fn stage(store: &Store, tenant: &str, envelope: &Envelope) -> Uuid {
    stage_order(store, tenant, "orders", envelope).await
}

async fn stage_order(store: &Store, tenant: &str, destination: &str, envelope: &Envelope) -> Uuid {
    let now = Utc::now();
    let mut scope = store.begin().await.unwrap();
    let id = scope
        .stage(
            "verified-source",
            tenant,
            envelope,
            &[Delivery::new(DeliveryKind::Local, destination, now)],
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
    let root_id = stage(&store, "tenant-a", &root).await;
    let refused_id = stage(&store, "tenant-refused", &refused).await;
    let retry_id = stage(&store, "tenant-a", &retry).await;
    let healthy_id = stage(&store, "tenant-a", &healthy).await;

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
    assert!(
        worker
            .handle_with_faults::<LegacyFault, RefusedOrder, _>(
                "faults",
                Codecs::default(),
                "faults",
                |_, _| Box::pin(async { Ok(()) })
            )
            .is_err()
    );
    assert_eq!(worker.run_once(8).await.unwrap(), 4);
    for (tenant, id, status) in [
        ("tenant-a", root_id, JobStatus::Dead),
        ("tenant-refused", refused_id, JobStatus::Dead),
        ("tenant-a", retry_id, JobStatus::Ready),
        ("tenant-a", healthy_id, JobStatus::Completed),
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

#[derive(Deserialize, Serialize)]
struct LegacyFault;

impl WireMessage for LegacyFault {
    const NAME: &'static str = "raddle.fault";
    const VERSION: u32 = 1;
}

#[tokio::test]
#[ignore = "requires fresh PostgreSQL DATABASE_URL and RADDLE_RABBITMQ_TEST_URI"]
async fn tracked_session_observes_only_its_confirmed_terminal_fault() {
    let pool = PgPool::connect(&std::env::var("DATABASE_URL").unwrap())
        .await
        .unwrap();
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    let broker = Connection::connect(&std::env::var("RADDLE_RABBITMQ_TEST_URI").unwrap())
        .await
        .unwrap();
    let queue = format!("raddle-tracked-fault-{}", Uuid::new_v4());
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
        .publisher(["tracked-fault", "other-sends"].map(|alias| Route {
            alias: alias.into(),
            exchange: String::new(),
            routing_key: queue.clone(),
        }))
        .await
        .unwrap();
    let policy = RetryPolicy::try_new(
        Duration::from_secs(1),
        Duration::from_secs(2),
        Duration::from_secs(5),
    )
    .unwrap();
    let mut sending = SendingPolicies::new(Default::default());
    sending.register("tracked-fault", None).unwrap();
    let mut outbox =
        OutboxWorker::new(store.clone(), publisher, policy).with_sending_policies(sending);

    let correlation = Uuid::new_v4();
    let root = Envelope::encode(&Order(10))
        .unwrap()
        .correlated(correlation, Uuid::new_v4())
        .unwrap();
    let other_tenant = Envelope::with_identity(root.id(), root.created_at(), &Order(11))
        .unwrap()
        .correlated(correlation, root.causation_id().unwrap())
        .unwrap();
    let other_root = Envelope::encode(&Order(12))
        .unwrap()
        .correlated(correlation, Uuid::new_v4())
        .unwrap();
    let success = Envelope::encode(&Order(13)).unwrap();
    let mut tracked = outbox.track_auto_faults("tenant-a", &root);
    stage_order(&store, "tenant-a", "tracked-orders", &root).await;
    stage_order(&store, "tenant-b", "other-orders", &other_tenant).await;
    stage_order(&store, "tenant-a", "other-orders", &other_root).await;
    stage_order(&store, "tenant-a", "other-orders", &success).await;

    fn process_order<'a>(
        order: &'a Order,
        scope: &'a mut Scope<'static>,
    ) -> FaultHandlerFuture<'a, RefusedOrder> {
        Box::pin(async move {
            if order.0 != 13 {
                return Err(FaultFailure::reject(RefusedOrder));
            }
            let original = scope.envelope().unwrap().unwrap();
            let tenant = scope.tenant().unwrap().to_owned();
            let outgoing = Envelope::encode(order)
                .unwrap()
                .correlated(original.id(), original.id())
                .unwrap();
            scope
                .stage(
                    "order-processed",
                    &tenant,
                    &outgoing,
                    &[Delivery::new(
                        DeliveryKind::Remote,
                        "other-sends",
                        Utc::now(),
                    )],
                )
                .await
                .unwrap();
            Ok(())
        })
    }

    let mut worker = Worker::new(store.clone(), policy);
    for (subscription, alias) in [
        ("tracked-orders", "tracked-fault"),
        ("other-orders", "other-sends"),
    ] {
        worker
            .handle_with_faults(subscription, Codecs::default(), alias, process_order)
            .unwrap();
    }
    assert_eq!(worker.run_once(8).await.unwrap(), 4);
    assert_eq!(outbox.run_once_for("other-sends", 8).await.unwrap(), 3);
    // All three neighbors really sent, and the root worker returned, but the
    // root's own outbox send has not been driven yet.
    let quiet = Duration::from_millis(50);
    assert!(matches!(
        tracked.next(quiet).await,
        Err(FaultObservationError::TimedOut)
    ));

    let (sent, observed) = tokio::join!(
        outbox.run_once_for("tracked-fault", 8),
        tracked.next(Duration::from_secs(5))
    );
    assert_eq!(sent.unwrap(), 1);
    let observed = observed.unwrap();
    assert_eq!(observed.correlation_id(), Some(correlation));
    assert_eq!(observed.causation_id(), Some(root.id()));
    assert_eq!(
        observed.headers().get(AUTO_PUBLISHED).map(String::as_str),
        Some("true")
    );
    let fault = observed.decode::<HandlerFault>().unwrap();
    assert_eq!(fault.message.as_u64(), Some(10));
    assert_eq!(fault.error_type, std::any::type_name::<RefusedOrder>());
    assert_eq!(fault.original_id, root.id());
    assert_eq!(fault.tenant, "tenant-a");
    assert!(matches!(
        tracked.next(quiet).await,
        Err(FaultObservationError::TimedOut)
    ));

    let mut delivered = Vec::new();
    for _ in 0..4 {
        let mut held = receiver
            .receive(Duration::from_secs(5))
            .await
            .unwrap()
            .unwrap();
        delivered.push(held.decode().unwrap());
        held.complete().await.unwrap();
    }
    let matching: Vec<_> = delivered
        .iter()
        .filter(|envelope| envelope.id() == observed.id())
        .collect();
    assert_eq!(matching.len(), 1);
    assert_eq!(matching[0].to_vec().unwrap(), observed.to_vec().unwrap());
    assert!(delivered.iter().any(|envelope| {
        envelope.causation_id() == Some(root.id())
            && envelope.correlation_id() == Some(correlation)
            && envelope
                .decode::<HandlerFault>()
                .is_ok_and(|fault| fault.tenant == "tenant-b" && fault.message.as_u64() == Some(11))
    }));
    assert!(delivered.iter().any(|envelope| {
        envelope.causation_id() == Some(other_root.id())
            && envelope.correlation_id() == Some(correlation)
            && envelope
                .decode::<HandlerFault>()
                .is_ok_and(|fault| fault.tenant == "tenant-a" && fault.message.as_u64() == Some(12))
    }));
    assert!(delivered.iter().any(|envelope| {
        envelope.causation_id() == Some(success.id())
            && envelope.decode::<Order>().is_ok_and(|order| order.0 == 13)
    }));
    assert!(receiver.receive(quiet).await.unwrap().is_none());
    receiver.close().await.unwrap();
    outbox.into_transport().close().await.unwrap();
    assert!(matches!(
        tracked.next(Duration::from_secs(2)).await,
        Err(FaultObservationError::Closed)
    ));
    broker.close().await.unwrap();
    pool.close().await;
}
