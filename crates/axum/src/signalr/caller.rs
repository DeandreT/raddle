use std::collections::BTreeSet;
use std::sync::Arc;

use raddle::wire::{Envelope, WireMessage};
use raddle_messaging::MessageContext;
use tokio::sync::mpsc::{self, error::TrySendError};

use super::{Error, Utf8Bytes, publication};

const REPLY_CAPACITY: usize = 4;

#[derive(Clone)]
pub(super) struct Caller {
    source: Arc<str>,
    replies: mpsc::Sender<Utf8Bytes>,
}

impl Caller {
    pub(super) fn channel(source: Arc<str>) -> (Self, mpsc::Receiver<Utf8Bytes>) {
        let (replies, receiver) = mpsc::channel(REPLY_CAPACITY);
        (Self { source, replies }, receiver)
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
/// Call this from a registered handler for an incoming hub invocation.
/// The hub binds the caller before dispatch independently of envelope data.
/// The reply is a new correlated `ReceiveMessage` publication, with no client
/// acknowledgment. Success only means the bounded connection queue accepted it.
/// This capability stays in the local context and is not stored in the envelope.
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
    permit.send(publication(&caller.source, &envelope)?);
    Ok(())
}
