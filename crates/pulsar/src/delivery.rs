use std::time::Duration;

use futures_util::StreamExt;
use pulsar::{Consumer, TokioExecutor, consumer::Message};
use raddle::wire::{Envelope, WireError};
use tokio::time::timeout;

use crate::Error;
use crate::connection::OPERATION_TIMEOUT;

/// Exclusive receiver retaining the broker's named subscription on each topic.
pub struct Receiver(pub(crate) Consumer<Vec<u8>, TokioExecutor>);

impl Receiver {
    /// Receives at most one unsettled delivery, or returns `None` on timeout.
    pub async fn receive(&mut self, wait: Duration) -> Result<Option<HeldMessage<'_>>, Error> {
        match timeout(wait, self.0.next()).await {
            Err(_) => Ok(None),
            Ok(None) => Err(Error::Closed),
            Ok(Some(Err(_))) => Err(Error::Broker),
            Ok(Some(Ok(message))) => Ok(Some(HeldMessage {
                consumer: &mut self.0,
                message,
            })),
        }
    }

    /// Detaches the receiver without deleting its subscription.
    pub async fn close(mut self) -> Result<(), Error> {
        timeout(OPERATION_TIMEOUT, self.0.close())
            .await
            .map_err(|_| Error::Broker)?
            .map_err(|_| Error::Broker)
    }
}

/// A delivery tied to the consumer that issued it. Dropping it does not ACK.
pub struct HeldMessage<'a> {
    consumer: &'a mut Consumer<Vec<u8>, TokioExecutor>,
    message: Message<Vec<u8>>,
}

impl HeldMessage<'_> {
    /// Topic supplied by the Pulsar client for this delivery, not an envelope header.
    pub fn topic(&self) -> &str {
        &self.message.topic
    }

    /// Decodes the canonical envelope using Raddle's default wire bounds.
    pub fn decode(&self) -> Result<Envelope, WireError> {
        Envelope::from_slice(&self.message.payload.data, Default::default())
    }

    /// Queues an individual Pulsar ACK after the caller commits its work.
    /// The client does not wait for a broker ACK receipt.
    pub async fn complete(self) -> Result<(), Error> {
        self.consumer
            .ack(&self.message)
            .await
            .map_err(|_| Error::Broker)
    }
}
