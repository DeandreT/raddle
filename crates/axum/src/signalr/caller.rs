use std::collections::BTreeSet;
use std::sync::Arc;

use raddle::wire::{Envelope, WireMessage};
use raddle_messaging::MessageContext;
use tokio::sync::mpsc::{self, error::TrySendError};

use super::connection::ConnectionTarget;
use super::group::{Groups, Membership, Registration};
use super::{Error, Utf8Bytes, publication};

const TARGETED_CAPACITY: usize = 4;

#[derive(Clone)]
pub(super) struct Caller {
    source: Arc<str>,
    operation: Arc<str>,
    replies: mpsc::Sender<Utf8Bytes>,
    pub(super) membership: Membership,
}

impl Caller {
    pub(super) fn channel(
        source: Arc<str>,
        operation: Arc<str>,
        groups: &Groups,
    ) -> (Self, mpsc::Receiver<Utf8Bytes>, Registration) {
        let (replies, receiver) = mpsc::channel(TARGETED_CAPACITY);
        let registration = groups.register(replies.clone(), operation.clone());
        let caller = Self {
            source,
            operation,
            replies,
            membership: registration.membership(),
        };
        (caller, receiver, registration)
    }

    pub(super) fn target(&self) -> ConnectionTarget {
        ConnectionTarget {
            id: self.membership.id(),
            source: self.source.clone(),
            operation: self.operation.clone(),
            frames: self.replies.downgrade(),
        }
    }
}

/// A targeted SignalR reply could not be queued.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum ReplyError {
    /// This context did not originate from a server-side SignalR invocation.
    #[error("message has no calling SignalR connection")]
    NoCaller,
    /// The originating connection no longer accepts replies.
    #[error("calling SignalR connection is closed")]
    Closed,
    /// The originating connection's reply queue is full.
    #[error("calling SignalR connection's reply queue is full")]
    Full,
    /// The application message did not encode as a native envelope.
    #[error("could not encode SignalR reply")]
    Encode,
    /// The native envelope could not be represented on this hub.
    #[error(transparent)]
    Publication(#[from] Error),
}

/// Queues a typed publication for the live connection that supplied `context`.
///
/// The caller binding is carried by the context (and its clones) from a
/// server-side `ReceiveMessage` dispatched through [`super::Hub::router_with_ingress`].
/// Other contexts, including newly dispatched child messages and native client
/// ingress, return [`ReplyError::NoCaller`].
///
/// This sends a new correlated publication using the hub's configured operation
/// without soliciting client acknowledgment. Success means submission to the original socket's
/// bounded queue; a disconnect can discard the publication before delivery.
/// An already closed queue returns [`ReplyError::Closed`]. The reply never
/// falls back to broadcast or follows the caller to a replacement connection.
pub fn respond_to_caller<M: WireMessage>(
    context: &MessageContext,
    message: &M,
) -> Result<(), ReplyError> {
    let caller = context.local_data::<Caller>().ok_or(ReplyError::NoCaller)?;
    // An inline bus handler runs on the socket's task, so waiting for queue
    // capacity here would wait on the very task that must drain the queue.
    let permit = caller.replies.try_reserve().map_err(|error| match error {
        TrySendError::Closed(()) => ReplyError::Closed,
        TrySendError::Full(()) => ReplyError::Full,
    })?;
    let envelope = Envelope::encode(message)
        .and_then(|envelope| context.outgoing(envelope, &BTreeSet::new()))
        .map_err(|_| ReplyError::Encode)?;
    permit.send(publication(&caller.source, &caller.operation, &envelope)?);
    Ok(())
}
