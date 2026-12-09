//! Shared receive admission and actual durable custody are distinct from settlement.
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use raddle::RuntimeBuilder;
use raddle::grouping::{Dispatch, GroupId};
use raddle::transport::{ReceiveEndpointMode, ReceiveIdempotencyError, ReceiveSettlement};
use raddle::wire::{Envelope, WireMessage};
use raddle_messaging::{
    BusBuilder, BusError, LocalQueue, QueueMode, QueueSettings, ReceiveAdmission,
    ReceiveIdempotency, TrustedOrigin,
};
use raddle_postgres::Store;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

#[derive(Serialize, Deserialize)]
struct Work;

impl WireMessage for Work {
    const NAME: &'static str = "test.receive-idempotency-modes";
    const VERSION: u32 = 1;
}

fn origin() -> TrustedOrigin {
    TrustedOrigin::authenticated("shop", "broker", None).unwrap()
}

#[tokio::test]
async fn inline_admission_and_uncertain_or_retry_outcomes_do_not_remember_the_id() {
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    let (queue, _runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    })
    .unwrap();
    let settings = Some(ReceiveIdempotency::default());
    assert!(matches!(
        builder.local_with_idempotency("orders", queue.clone(), settings),
        Err(BusError::ReceiveIdempotency(
            ReceiveIdempotencyError::LocalQueue
        ))
    ));
    builder.local("orders", queue).unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    builder
        .handle::<Work, _, _>("orders", {
            let calls = calls.clone();
            move |Work, _| {
                calls.fetch_add(1, Ordering::Relaxed);
                async { Ok(()) }
            }
        })
        .unwrap();
    let endpoint = builder
        .build()
        .receiving_endpoint_with_idempotency("orders", origin(), settings)
        .unwrap();
    assert_eq!(endpoint.endpoint(), "orders");
    assert_eq!(endpoint.mode(), ReceiveEndpointMode::Inline);
    let envelope = Envelope::encode(&Work).unwrap();
    for settlement in [
        ReceiveSettlement::Uncertain,
        ReceiveSettlement::Retry,
        ReceiveSettlement::ConfirmedCompletion,
    ] {
        assert_eq!(
            endpoint.dispatch_delivery(envelope.clone()).await.unwrap(),
            ReceiveAdmission::InlineCompleted
        );
        endpoint.settled(envelope.id(), settlement);
    }
    let grouped_copy = envelope
        .clone()
        .with_dispatch(Dispatch::resolved(Some(GroupId::new("orders")), None))
        .unwrap();
    assert!(matches!(
        endpoint.dispatch_delivery(grouped_copy).await,
        Err(BusError::Wire(_))
    ));
    assert_eq!(
        endpoint.clone().dispatch_delivery(envelope).await.unwrap(),
        ReceiveAdmission::Duplicate
    );
    assert_eq!(
        endpoint
            .dispatch_delivery(Envelope::encode(&Work).unwrap())
            .await
            .unwrap(),
        ReceiveAdmission::InlineCompleted
    );
    assert_eq!(calls.load(Ordering::Relaxed), 4);
}

struct ReceiverWarnings(Arc<AtomicUsize>);

impl tracing::Subscriber for ReceiverWarnings {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata
            .target()
            .ends_with("transport::receive_idempotency")
            && *metadata.level() == tracing::Level::WARN
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}

    fn event(&self, _: &tracing::Event<'_>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires a disposable PostgreSQL DATABASE_URL"]
async fn durable_ignores_the_option_with_warning_and_keeps_inbox_custody(pool: PgPool) {
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.durable("orders", Store::new(pool.clone())).unwrap();
    let bus = builder.build();
    let warnings = Arc::new(AtomicUsize::new(0));
    let endpoint = tracing::subscriber::with_default(ReceiverWarnings(warnings.clone()), || {
        bus.receiving_endpoint_with_idempotency(
            "orders",
            origin(),
            Some(ReceiveIdempotency::default()),
        )
        .unwrap()
    });
    assert_eq!(warnings.load(Ordering::Relaxed), 1);
    assert_eq!(endpoint.mode(), ReceiveEndpointMode::Durable);
    let envelope = Envelope::encode(&Work).unwrap();
    assert_eq!(
        endpoint.dispatch_delivery(envelope.clone()).await.unwrap(),
        ReceiveAdmission::DurableAdmitted
    );
    endpoint.settled(envelope.id(), ReceiveSettlement::ConfirmedCompletion);
    assert_eq!(
        endpoint.dispatch_delivery(envelope.clone()).await.unwrap(),
        ReceiveAdmission::DurableAdmitted
    );
    let stored: (i64, i64) = sqlx::query_as(
        "SELECT count(*), count(*) FILTER (WHERE status='ready' AND attempts=0)
         FROM raddle_jobs WHERE tenant='shop' AND destination='orders'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(stored, (1, 1));
}
