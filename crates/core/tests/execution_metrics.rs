//! Collect ordinary local invocation metrics through an in-process SDK exporter.
#![cfg(feature = "execution-metrics")]
#![allow(clippy::unwrap_used)]

use std::any::type_name;
use std::time::Duration;

use opentelemetry::KeyValue;
use opentelemetry::metrics::MeterProvider;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, Metric, MetricData, ResourceMetrics};
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, PeriodicReader, SdkMeterProvider};
use raddle::{ExecutionError, Request, RuntimeBuilder};

const SOURCE: &str = "orders";
const METER: &str = "raddle";
const DURATION: &str = "raddle.handler.execution.duration";
const FAILURES: &str = "raddle.handler.execution.failures";

struct PlaceOrder(u64);

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("order {0} was rejected")]
struct Rejected(u64);

impl Request for PlaceOrder {
    type Reply = u64;
    type Error = Rejected;
}

fn collect(provider: &SdkMeterProvider, exporter: &InMemoryMetricExporter) -> ResourceMetrics {
    exporter.reset();
    provider.force_flush().unwrap();
    let mut snapshots = exporter.get_finished_metrics().unwrap();
    assert_eq!(snapshots.len(), 1);
    snapshots.pop().unwrap()
}

fn metric<'a>(snapshot: &'a ResourceMetrics, name: &str) -> Option<&'a Metric> {
    let mut scopes = snapshot.scope_metrics();
    let scope = scopes.next().unwrap();
    assert_eq!(scope.scope().name(), METER);
    assert!(scopes.next().is_none());
    scope.metrics().find(|metric| metric.name() == name)
}

fn assert_attributes<'a>(attributes: impl Iterator<Item = &'a KeyValue>, expected: &[KeyValue]) {
    let actual: Vec<_> = attributes.collect();
    assert_eq!(actual.len(), expected.len());
    for attribute in expected {
        assert!(
            actual.contains(&attribute),
            "missing {attribute:?} in {actual:?}"
        );
    }
}

fn assert_duration(snapshot: &ResourceMetrics, expected_count: u64) {
    let duration = metric(snapshot, DURATION).unwrap();
    assert_eq!(duration.unit(), "ms");
    let AggregatedMetrics::F64(MetricData::Histogram(histogram)) = duration.data() else {
        panic!("expected a floating-point duration histogram");
    };
    let mut points = histogram.data_points();
    let point = points.next().unwrap();
    assert!(points.next().is_none());
    assert_eq!(point.count(), expected_count);
    assert!(point.bounds().eq([
        1., 2., 5., 10., 25., 50., 100., 250., 500., 1000., 2500., 5000., 10000., 30000., 60000.,
    ]));
    assert_eq!(point.bucket_counts().count(), 16);
    assert_eq!(point.bucket_counts().sum::<u64>(), expected_count);
    assert!(point.sum().is_finite() && point.sum() >= 0.0);
    assert_attributes(
        point.attributes(),
        &[
            KeyValue::new("source", SOURCE),
            KeyValue::new("message.type", type_name::<PlaceOrder>()),
        ],
    );
}

#[tokio::test]
async fn completed_invocations_record_duration_and_only_handler_errors_count_as_failures() {
    let exporter = InMemoryMetricExporter::default();
    let reader = PeriodicReader::builder(exporter.clone())
        .with_interval(Duration::from_secs(3600))
        .build();
    let provider = SdkMeterProvider::builder().with_reader(reader).build();
    let mut builder =
        RuntimeBuilder::default().with_execution_metrics(&provider.meter(METER), SOURCE);
    builder
        .handle(|order: PlaceOrder| async move {
            if order.0 == 42 {
                Ok(order.0)
            } else {
                Err(Rejected(order.0))
            }
        })
        .unwrap();
    let runtime = builder.build();

    assert_eq!(runtime.invoke(PlaceOrder(42)).await.unwrap(), 42);
    let success = collect(&provider, &exporter);
    assert_duration(&success, 1);
    assert!(metric(&success, FAILURES).is_none());

    assert!(matches!(
        runtime.clone().invoke(PlaceOrder(99)).await,
        Err(ExecutionError::Handler(Rejected(99)))
    ));
    runtime.close();
    assert!(matches!(
        runtime.invoke(PlaceOrder(42)).await,
        Err(ExecutionError::Closed)
    ));
    let completed = collect(&provider, &exporter);
    assert_duration(&completed, 2);
    let failures = metric(&completed, FAILURES).unwrap();
    let AggregatedMetrics::U64(MetricData::Sum(counter)) = failures.data() else {
        panic!("expected an unsigned failure counter");
    };
    assert!(counter.is_monotonic());
    let mut points = counter.data_points();
    let point = points.next().unwrap();
    assert!(points.next().is_none());
    assert_eq!(point.value(), 1);
    assert_attributes(
        point.attributes(),
        &[
            KeyValue::new("source", SOURCE),
            KeyValue::new("message.type", type_name::<PlaceOrder>()),
            KeyValue::new("exception.type", type_name::<Rejected>()),
        ],
    );
    provider.shutdown().unwrap();
}
