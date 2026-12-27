use std::time::Duration;

use futures_util::StreamExt;
use pulsar::TokioExecutor;
use pulsar::consumer::Message;
use pulsar::reader::Reader;
use raddle::wire::{Envelope, WireError};
use tokio::time::timeout;

use crate::Error;

/// A live, caller-polled Pulsar reader with no durable subscription.
///
/// Each attachment has its own position. Dropping it abandons buffered
/// deliveries and lets the client detach asynchronously. A new reader
/// starts at the current tail. No catch-up is guaranteed after a disconnect.
pub struct Tail(pub(crate) Reader<Vec<u8>, TokioExecutor>);

impl Tail {
    /// Waits for the next live message, returning `None` on an idle timeout.
    ///
    /// There is no application settlement. The SDK queues ACKs only on this
    /// reader's own non-durable cursor.
    pub async fn receive(&mut self, wait: Duration) -> Result<Option<TailMessage>, Error> {
        match timeout(wait, self.next()).await {
            Ok(result) => result.map(Some),
            Err(_) => Ok(None),
        }
    }

    pub(crate) async fn next(&mut self) -> Result<TailMessage, Error> {
        self.0
            .next()
            .await
            .ok_or(Error::Closed)?
            .map(TailMessage)
            .map_err(|_| Error::Broker)
    }
}

/// An owned live message with no application ACK or redelivery operation.
pub struct TailMessage(Message<Vec<u8>>);

impl TailMessage {
    /// Topic supplied by the Pulsar client for this message.
    pub fn topic(&self) -> &str {
        &self.0.topic
    }

    /// Decodes the canonical envelope using Raddle's default wire bounds.
    pub fn decode(&self) -> Result<Envelope, WireError> {
        Envelope::from_slice(&self.0.payload.data, Default::default())
    }
}

#[cfg(feature = "handler-tail")]
mod handlers {
    use raddle::wire::WireError;
    use raddle_messaging::{BusError, Cancellation, InlineIngress, QueueError};

    use super::{Error, Tail};

    /// Failure while listening through an inline handler binding.
    #[derive(Debug, thiserror::Error)]
    #[non_exhaustive]
    pub enum TailHandlerError {
        /// The live reader stopped or reported a broker failure.
        #[error("Pulsar hot-tail reader failed")]
        Reader(#[from] Error),
        /// The delivery did not contain a valid Raddle envelope.
        #[error("invalid hot-tail envelope")]
        Decode(#[from] WireError),
        /// The bound inline handler did not complete successfully.
        #[error("hot-tail handler dispatch failed")]
        Dispatch(#[from] BusError),
    }

    impl Tail {
        /// Drives this reader through registered inline handlers at the
        /// application-configured endpoint and trusted origin.
        ///
        /// Cancellation returns `Ok(())`; errors stop the listener. Both
        /// release the reader. Dropping this future also stops the reader and
        /// any unfinished inline job. A handler failure is reported to the
        /// caller and detaches this reader: there is no broker-backed retry,
        /// native dead-letter publication, or rollback of effects. A new
        /// reader starts at the current tail, so it cannot recover that error
        /// by reopening.
        pub async fn listen(
            mut self,
            ingress: &InlineIngress,
            cancellation: &Cancellation,
        ) -> Result<(), TailHandlerError> {
            let listen = async {
                loop {
                    let envelope = self.next().await?.decode()?;
                    match ingress.dispatch(envelope, cancellation).await {
                        Err(BusError::Queue(QueueError::Cancelled))
                            if cancellation.is_cancelled() =>
                        {
                            return Ok(());
                        }
                        result => result?,
                    }
                }
            };
            tokio::select! {
                biased;
                () = cancellation.cancelled() => Ok(()),
                result = listen => result,
            }
        }
    }
}

#[cfg(feature = "handler-tail")]
pub use handlers::TailHandlerError;
