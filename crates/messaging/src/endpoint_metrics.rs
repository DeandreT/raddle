use opentelemetry::KeyValue;
use opentelemetry::metrics::{Counter, Meter};

use crate::{EndpointObservation, ObservedOperation};

/// OpenTelemetry counter for completed outcomes at selected bus endpoints.
///
/// Clone the recorder into each [`crate::BusBuilder::wire_tap`] to observe.
/// Remote outcomes are publisher confirmations or failures; they do not imply
/// consumer acknowledgement or durable outbox completion.
#[derive(Clone)]
pub struct EndpointMetrics {
    outcomes: Counter<u64>,
}

impl EndpointMetrics {
    /// Creates a counter using the application's meter and registered SDK.
    pub fn new(meter: &Meter) -> Self {
        let outcomes = meter
            .u64_counter("raddle.messaging.endpoint.outcomes")
            .with_description("Completed bus publication and handler outcomes")
            .with_unit("{operation}")
            .build();
        Self { outcomes }
    }

    /// Records one completed operation. Message identity, tenant, headers and
    /// errors are deliberately excluded from the metric attributes.
    pub fn record(&self, event: &EndpointObservation) {
        let operation = match event.operation {
            ObservedOperation::Handle => "handle",
            ObservedOperation::DurableHandle => "durable_handle",
            ObservedOperation::Publish => "publish",
        };
        let outcome = if event.succeeded {
            "success"
        } else {
            "failure"
        };
        self.outcomes.add(
            1,
            &[
                KeyValue::new("destination", event.endpoint.clone()),
                KeyValue::new("message.type", event.contract.clone()),
                KeyValue::new("message.version", i64::from(event.version)),
                KeyValue::new("operation", operation),
                KeyValue::new("outcome", outcome),
            ],
        );
    }
}
