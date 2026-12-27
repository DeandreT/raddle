use std::time::Duration;

use raddle::wire::{Envelope, WireMessage};
use tokio::sync::mpsc;
use uuid::Uuid;

use crate::{AUTO_PUBLISHED, HandlerFault};

/// Wait failure for a tracked outbox notification.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum FaultObservationError {
    /// No matching confirmed send was observed before the deadline.
    #[error("timed out waiting for a confirmed terminal fault")]
    TimedOut,
    /// The outbox was dropped or attached to another tracked root.
    #[error("terminal fault observation closed")]
    Closed,
}

/// An in-process view of confirmed auto-fault sends for one tenant and root.
///
/// Tracking keeps up to two pending observations and drops additional sends
/// while full. It does not block publication, replay sends or deduplicate
/// transport retries. The auto marker identifies the native publisher convention;
/// it is not an authentication token.
pub struct TrackedFaults {
    receiver: mpsc::Receiver<Envelope>,
}

impl TrackedFaults {
    /// Waits for the next matching envelope without driving any handlers or sends.
    /// After a timeout, another call can still observe a later send.
    pub async fn next(&mut self, timeout: Duration) -> Result<Envelope, FaultObservationError> {
        tokio::time::timeout(timeout, self.receiver.recv())
            .await
            .map_err(|_| FaultObservationError::TimedOut)?
            .ok_or(FaultObservationError::Closed)
    }
}

pub(crate) struct FaultObserver {
    tenant: String,
    root: Uuid,
    correlation: Uuid,
    sender: mpsc::Sender<Envelope>,
}

impl FaultObserver {
    pub(crate) fn attach(tenant: &str, original: &Envelope) -> (Self, TrackedFaults) {
        let (sender, receiver) = mpsc::channel(2);
        let root = original.id();
        (
            Self {
                tenant: tenant.to_owned(),
                root,
                correlation: original.correlation_id().unwrap_or(root),
                sender,
            },
            TrackedFaults { receiver },
        )
    }

    pub(crate) fn sent(&self, tenant: &str, envelope: &Envelope) {
        if tenant == self.tenant
            && envelope.correlation_id() == Some(self.correlation)
            && envelope.causation_id() == Some(self.root)
            && envelope.contract() == HandlerFault::NAME
            && envelope.headers().get(AUTO_PUBLISHED).map(String::as_str) == Some("true")
            && let Ok(slot) = self.sender.try_reserve()
        {
            slot.send(envelope.clone());
        }
    }
}
