use std::any::type_name;
use std::time::Duration;

use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Histogram, Meter};

use crate::Request;

pub(crate) struct ExecutionMetrics {
    duration: Histogram<f64>,
    failures: Counter<u64>,
    source: KeyValue,
}

impl ExecutionMetrics {
    pub(crate) fn new(meter: &Meter, source: String) -> Self {
        Self {
            duration: meter
                .f64_histogram("raddle.handler.execution.duration")
                .with_description("Elapsed time of a completed local request invocation")
                .with_unit("ms")
                .with_boundaries(vec![
                    1., 2., 5., 10., 25., 50., 100., 250., 500., 1000., 2500., 5000., 10000.,
                    30000., 60000.,
                ])
                .build(),
            failures: meter
                .u64_counter("raddle.handler.execution.failures")
                .with_description("Local request invocations that returned a handler error")
                .build(),
            source: KeyValue::new("source", source),
        }
    }

    pub(crate) fn record<M: Request>(&self, duration: Duration, failed: bool) {
        let attributes = [
            self.source.clone(),
            KeyValue::new("message.type", type_name::<M>()),
        ];
        self.duration
            .record(duration.as_secs_f64() * 1_000.0, &attributes);
        if failed {
            let [source, message] = attributes;
            self.failures.add(
                1,
                &[
                    source,
                    message,
                    KeyValue::new("exception.type", type_name::<M::Error>()),
                ],
            );
        }
    }
}
