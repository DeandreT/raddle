use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use raddle::wire::Envelope;
use uuid::Uuid;

pub(crate) type WireTap = Arc<dyn Fn(EndpointObservation) + Send + Sync>;

/// The operation observed at a configured bus endpoint.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ObservedOperation {
    /// Local handler finished with a result.
    Handle,
    /// A durable handler attempt reported its transaction outcome before settlement/retry.
    DurableHandle,
    /// Remote publisher finished with a confirmation or failure.
    Publish,
}

/// Payload-free outcome; message bodies, headers, identity claims, and error
/// text are not passed to the tap.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct EndpointObservation {
    /// Configured endpoint alias.
    pub endpoint: String,
    /// Stable wire contract.
    pub contract: String,
    /// Exact wire version.
    pub version: u32,
    /// Original identity.
    pub message_id: Uuid,
    /// Observed boundary.
    pub operation: ObservedOperation,
    /// The local handler or remote publisher reported success.
    pub succeeded: bool,
}

impl EndpointObservation {
    pub(crate) fn new(endpoint: &str, envelope: &Envelope, operation: ObservedOperation) -> Self {
        Self {
            endpoint: endpoint.to_owned(),
            contract: envelope.contract().to_owned(),
            version: envelope.version(),
            message_id: envelope.id(),
            operation,
            succeeded: false,
        }
    }

    pub(crate) fn record(mut self, tap: &WireTap, succeeded: bool) {
        self.succeeded = succeeded;
        let _ = catch_unwind(AssertUnwindSafe(|| tap(self)));
    }
}
