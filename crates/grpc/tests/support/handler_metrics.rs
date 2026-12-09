use std::any::type_name;
use std::time::Duration;

use opentelemetry::KeyValue;
use opentelemetry::metrics::MeterProvider;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
use opentelemetry_sdk::metrics::{
    InMemoryMetricExporter, PeriodicReader, SdkMeterProvider, Temporality,
};
use raddle::RuntimeBuilder;
use raddle_grpc::Authenticated;

use super::telemetry::{LookupRequest, TelemetryError};

const SOURCE: &str = "hosted-telemetry";
const METER: &str = "raddle-grpc-test";

pub(super) struct Probe {
    exporter: InMemoryMetricExporter,
    provider: SdkMeterProvider,
}

impl Probe {
    pub(super) fn configure(runtime: RuntimeBuilder) -> (Self, RuntimeBuilder) {
        let exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(exporter.clone())
            .with_interval(Duration::from_secs(3600))
            .build();
        let provider = SdkMeterProvider::builder().with_reader(reader).build();
        let runtime = runtime.with_execution_metrics(&provider.meter(METER), SOURCE);
        (Self { exporter, provider }, runtime)
    }

    pub(super) fn assert_cumulative(&self, durations: u64, failures: u64) {
        // Reset only the exported snapshots. The SDK keeps aggregating cumulatively.
        self.exporter.reset();
        self.provider.force_flush().unwrap();
        let snapshots = self.exporter.get_finished_metrics().unwrap();
        assert_eq!(snapshots.len(), 1);
        let mut scopes = snapshots[0].scope_metrics();
        let scope = scopes.next().unwrap();
        assert_eq!(scope.scope().name(), METER);
        assert!(scopes.next().is_none());
        let metrics: Vec<_> = scope.metrics().collect();
        assert_eq!(metrics.len(), if failures == 0 { 1 } else { 2 });
        let duration = metrics
            .iter()
            .find(|metric| metric.name() == "raddle.handler.execution.duration")
            .unwrap();
        assert_eq!(duration.unit(), "ms");
        let AggregatedMetrics::F64(MetricData::Histogram(histogram)) = duration.data() else {
            panic!("expected the handler duration histogram");
        };
        assert_eq!(histogram.temporality(), Temporality::Cumulative);
        let mut points = histogram.data_points();
        let point = points.next().unwrap();
        assert!(points.next().is_none());
        assert_eq!(point.count(), durations);
        assert!(point.sum().is_finite() && point.sum() >= 0.0);
        let tags = [
            KeyValue::new("source", SOURCE),
            KeyValue::new("message.type", type_name::<Authenticated<LookupRequest>>()),
        ];
        assert_attributes(point.attributes(), &tags);

        let counter = metrics
            .iter()
            .find(|metric| metric.name() == "raddle.handler.execution.failures");
        if failures == 0 {
            assert!(counter.is_none());
            return;
        }
        let AggregatedMetrics::U64(MetricData::Sum(counter)) = counter.unwrap().data() else {
            panic!("expected the handler failure counter");
        };
        assert_eq!(counter.temporality(), Temporality::Cumulative);
        assert!(counter.is_monotonic());
        let mut points = counter.data_points();
        let point = points.next().unwrap();
        assert!(points.next().is_none());
        assert_eq!(point.value(), failures);
        let [source, message_type] = tags;
        assert_attributes(
            point.attributes(),
            &[
                source,
                message_type,
                KeyValue::new("exception.type", type_name::<TelemetryError>()),
            ],
        );
    }

    pub(super) fn shutdown(self) {
        self.provider.shutdown().unwrap();
    }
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
