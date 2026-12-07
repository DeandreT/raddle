use std::sync::Arc;

use raddle::wire::Envelope;
use raddle_messaging::MessageContext;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc::{OwnedPermit, WeakSender, error::TrySendError};
use uuid::Uuid;

use super::{Error, Hub, Utf8Bytes, caller::Caller, publication};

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

/// A serializable selector for a live connection on its original hub.
///
/// Carry this in a server-created typed workflow message. The selector is not
/// proof of authorization, a socket handle, or an address that survives hub
/// restart or reconnect.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(transparent)]
pub struct ConnectionSelector(Uuid);

/// Captures the socket selected by actual server-side `ReceiveMessage` ingress.
///
/// This never reads an envelope header or body. Capture it from the initial
/// registered handler (or its context clone), then carry it in a trusted
/// continuation. A later dispatch has no caller binding of its own.
pub fn calling_connection_selector(context: &MessageContext) -> Option<ConnectionSelector> {
    let caller = context.local_data::<Caller>()?;
    Some(ConnectionSelector(caller.membership.id()))
}

impl Hub {
    /// Resolves a selector from an authorized application continuation on this
    /// hub. The handler must only pass selectors captured at trusted ingress
    /// and carried on server-owned routes. Deserializing a selector does not
    /// authorize it. No client metadata is consulted.
    ///
    /// A missing, disconnected, or foreign connection returns
    /// [`ConnectionPublishError::Closed`], with no fallback to broadcast.
    pub fn resolve_connection(
        &self,
        selector: ConnectionSelector,
    ) -> Result<ConnectionTarget, ConnectionPublishError> {
        let (frames, operation) = self
            .groups
            .publication_target(selector.0)
            .ok_or(ConnectionPublishError::Closed)?;
        Ok(ConnectionTarget {
            id: selector.0,
            source: self.source.clone(),
            operation,
            frames,
        })
    }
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
