use std::sync::Arc;

use raddle::wire::Envelope;
use raddle_messaging::MessageContext;
use tokio::sync::mpsc::{OwnedPermit, WeakSender, error::TrySendError};
use uuid::Uuid;

use super::{Error, Utf8Bytes, caller::Caller, publication};

/// A server-issued target for one connection on its original hub.
///
/// The application may retain this target after the incoming handler returns.
/// It carries no socket ownership, cannot be serialized, and does not follow
/// a reconnect. Application policy decides which targets to retain and use.
#[derive(Clone)]
pub struct ConnectionTarget {
    pub(super) id: Uuid,
    pub(super) source: Arc<str>,
    pub(super) operation: Arc<str>,
    pub(super) frames: WeakSender<Utf8Bytes>,
}

/// Gets the target from the original server-side `ReceiveMessage` dispatch
/// context (or a clone of that context). A new local or child dispatch and
/// native client ingress have no target. No wire field supplies this handle.
pub fn calling_connection(context: &MessageContext) -> Option<ConnectionTarget> {
    context.local_data::<Caller>().map(Caller::target)
}

/// An explicit connection publication could not be queued.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum ConnectionPublishError {
    /// The original socket no longer accepts publications.
    #[error("targeted SignalR connection is closed")]
    Closed,
    /// The original socket's targeted queue is full.
    #[error("targeted SignalR connection's queue is full")]
    Full,
    /// The envelope could not be represented on the original hub.
    #[error(transparent)]
    Publication(#[from] Error),
}

impl ConnectionTarget {
    /// Queues the original envelope on this connection's configured publication operation.
    ///
    /// Success means submission to the bounded queue, with no acknowledgment
    /// or guarantee of receipt. A closed target never falls back to broadcast
    /// or a replacement connection.
    pub fn publish(&self, envelope: &Envelope) -> Result<(), ConnectionPublishError> {
        self.reserve()?
            .send(publication(&self.source, &self.operation, envelope)?);
        Ok(())
    }

    pub(super) fn reserve(&self) -> Result<OwnedPermit<Utf8Bytes>, ConnectionPublishError> {
        let sender = self
            .frames
            .upgrade()
            .ok_or(ConnectionPublishError::Closed)?;
        sender.try_reserve_owned().map_err(|error| match error {
            TrySendError::Closed(_) => ConnectionPublishError::Closed,
            TrySendError::Full(_) => ConnectionPublishError::Full,
        })
    }

    /// Waits for the original socket's outbound queue to close. This does
    /// not confirm delivery of previously queued publications.
    pub async fn closed(&self) {
        if let Some(sender) = self.frames.upgrade() {
            sender.closed().await;
        }
    }
}
