//! SDK observations of ordinary PostgreSQL custody and worker settlements.
#![cfg(feature = "store-metrics")]
#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use chrono::{TimeDelta, Utc};
use opentelemetry::KeyValue;
use opentelemetry::metrics::MeterProvider;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData, ResourceMetrics};
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, PeriodicReader, SdkMeterProvider};
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_postgres::{
    Delivery, DeliveryKind, Error, FaultFailure, HandlerFailure, JobStatus, OutboxWorker,
    RetryPolicy, Store, Worker,
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

#[derive(Serialize, Deserialize)]
struct Work(Option<bool>);

impl WireMessage for Work {
    const NAME: &'static str = "test.store-metrics";
    const VERSION: u32 = 1;
}

#[derive(Default)]
struct ConfirmingTransport(AtomicUsize);

impl Transport for ConfirmingTransport {
    async fn publish(&self, _: &str, _: &Envelope) -> Result<(), TransportError> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

fn collect(provider: &SdkMeterProvider, exporter: &InMemoryMetricExporter) -> ResourceMetrics {
    exporter.reset();
    provider.force_flush().unwrap();
    exporter.get_finished_metrics().unwrap().pop().unwrap()
}

fn label(attributes: impl Iterator<Item = KeyValue>, key: &str) -> String {
    let attributes: Vec<_> = attributes.collect();
    assert_eq!(attributes.len(), 2);
    assert!(attributes.contains(&KeyValue::new("store", "orders-db")));
    attributes
        .iter()
        .find(|attribute| attribute.key.as_str() == key)
        .unwrap()
        .value
        .as_str()
        .into_owned()
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn store_metrics_count_fenced_settlements_and_sample_real_queue_depths(pool: PgPool) {
    let exporter = InMemoryMetricExporter::default();
    let reader = PeriodicReader::builder(exporter.clone())
        .with_interval(Duration::from_secs(3600))
        .build();
    let provider = SdkMeterProvider::builder().with_reader(reader).build();
    let store = Store::new(pool.clone())
        .with_metrics(&provider.meter("raddle"), "orders-db")
        .unwrap();
    let now = Utc::now();
    let mut stage = store.begin().await.unwrap();
    let mut ids = Vec::new();
    for (kind, destination, due, succeeds) in [
        (DeliveryKind::Local, "orders", now, Some(true)),
        (DeliveryKind::Local, "orders", now, Some(false)),
        (DeliveryKind::Local, "orders", now, None),
        (DeliveryKind::Local, "faulting-orders", now, Some(false)),
        (DeliveryKind::Remote, "confirmed", now, Some(true)),
        (DeliveryKind::Remote, "rejected-by-store", now, Some(true)),
        (
            DeliveryKind::Local,
            "orders",
            now + TimeDelta::hours(1),
            Some(true),
        ),
        (
            DeliveryKind::ExclusiveInbox,
            "exclusive-orders",
            now,
            Some(true),
        ),
        (
            DeliveryKind::LeaderPinnedInbox,
            "leader-orders",
            now,
            Some(true),
        ),
        (DeliveryKind::SameStoreQueue, "transfer", now, Some(true)),
    ] {
        let delivery = Delivery::new(kind, destination, due);
        ids.push(
            stage
                .stage(
                    "test",
                    "tenant",
                    &Envelope::encode(&Work(succeeds)).unwrap(),
                    &[delivery],
                )
                .await
                .unwrap()[0],
        );
    }
    stage.commit(now).await.unwrap();
    let statistics = store.statistics("tenant").await.unwrap();
    assert_eq!(
        (statistics.ready, statistics.active, statistics.due),
        (10, 0, 9)
    );
    store.sample_queue_metrics().await.unwrap();
    let initial = collect(&provider, &exporter);
    let scope = initial.scope_metrics().next().unwrap();
    assert!(
        scope
            .metrics()
            .all(|metric| metric.name() != "raddle.postgres.store.settlements")
    );
    let depth = scope
        .metrics()
        .find(|metric| metric.name() == "raddle.postgres.store.queue.messages")
        .unwrap();
    assert_eq!(depth.unit(), "{delivery}");
    let AggregatedMetrics::I64(MetricData::Gauge(depth)) = depth.data() else {
        panic!("expected queue depth gauge");
    };
    let values: BTreeMap<_, _> = depth
        .data_points()
        .map(|point| (label(point.attributes().cloned(), "queue"), point.value()))
        .collect();
    assert_eq!(
        values,
        BTreeMap::from([
            ("inbox".into(), 6),
            ("outbox".into(), 3),
            ("scheduled".into(), 1)
        ])
    );

    let retry = RetryPolicy::try_new(
        Duration::from_secs(3600),
        Duration::from_secs(3600),
        Duration::from_secs(5),
    )
    .unwrap();
    let mut inbox = Worker::new(store.clone(), retry);
    inbox
        .handle::<Work, _>("orders", Codecs::default(), |Work(succeeds), _| {
            Box::pin(async move {
                match succeeds {
                    Some(true) => Ok(()),
                    Some(false) => Err(HandlerFailure::Reject),
                    None => Err(HandlerFailure::Retry),
                }
            })
        })
        .unwrap();
    inbox
        .handle_with_faults::<Work, std::io::Error, _>(
            "faulting-orders",
            Codecs::default(),
            "order-faults",
            |_, _| Box::pin(async { Err(FaultFailure::reject(std::io::Error::other("rejected"))) }),
        )
        .unwrap();
    assert_eq!(inbox.run_once(8).await.unwrap(), 4);
    let outbox = OutboxWorker::new(
        store.clone(),
        ConfirmingTransport::default(),
        RetryPolicy::default(),
    );
    assert_eq!(outbox.run_once_for("confirmed", 8).await.unwrap(), 1);

    // SQL refusal after the normal transport confirms cannot count as a
    // successful store settlement, even though the publisher accepted it.
    sqlx::query(
        "ALTER TABLE raddle_jobs ADD CONSTRAINT test_settlement_refusal
         CHECK (destination <> 'rejected-by-store' OR status <> 'completed')",
    )
    .execute(&pool)
    .await
    .unwrap();
    assert!(matches!(
        outbox.run_once_for("rejected-by-store", 8).await,
        Err(Error::Database(_))
    ));
    assert_eq!(outbox.into_transport().0.load(Ordering::Relaxed), 2);
    for (id, expected) in ids.into_iter().zip([
        JobStatus::Completed,
        JobStatus::Dead,
        JobStatus::Ready,
        JobStatus::Dead,
        JobStatus::Completed,
        JobStatus::Active,
        JobStatus::Ready,
        JobStatus::Ready,
        JobStatus::Ready,
        JobStatus::Ready,
    ]) {
        assert_eq!(
            store.inspect("tenant", id).await.unwrap().unwrap().status,
            expected
        );
    }
    store.sample_queue_metrics().await.unwrap();
    let final_sample = collect(&provider, &exporter);
    let scope = final_sample.scope_metrics().next().unwrap();
    let metric = scope
        .metrics()
        .find(|metric| metric.name() == "raddle.postgres.store.settlements")
        .unwrap();
    assert_eq!(metric.unit(), "{delivery}");
    let AggregatedMetrics::U64(MetricData::Sum(settlements)) = metric.data() else {
        panic!("expected settlement counter");
    };
    assert!(settlements.is_monotonic());
    let counts: BTreeMap<_, _> = settlements
        .data_points()
        .map(|point| (label(point.attributes().cloned(), "outcome"), point.value()))
        .collect();
    assert_eq!(
        counts,
        BTreeMap::from([
            ("completed".into(), 2),
            ("dead_lettered".into(), 2),
            ("retry_scheduled".into(), 1),
        ])
    );
    let depth = scope
        .metrics()
        .find(|metric| metric.name() == "raddle.postgres.store.queue.messages")
        .unwrap();
    let AggregatedMetrics::I64(MetricData::Gauge(depth)) = depth.data() else {
        panic!("expected queue depth gauge");
    };
    let values: BTreeMap<_, _> = depth
        .data_points()
        .map(|point| (label(point.attributes().cloned(), "queue"), point.value()))
        .collect();
    assert_eq!(
        values,
        BTreeMap::from([
            ("inbox".into(), 2),
            ("outbox".into(), 3),
            ("scheduled".into(), 2),
        ])
    );
    provider.shutdown().unwrap();
}
