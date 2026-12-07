use std::time::Duration;

use futures_util::StreamExt;
use pulsar::{Consumer, TokioExecutor, consumer::Message};
use raddle::wire::{Envelope, WireError};
use tokio::time::timeout;

use crate::connection::OPERATION_TIMEOUT;
use crate::{Error, ReplayMessageId};

/// Receiver retaining the broker's named subscription on each topic.
pub struct Receiver {
    consumer: Consumer<Vec<u8>, TokioExecutor>,
    native_retry: bool,
}

impl Receiver {
    pub(crate) fn new(consumer: Consumer<Vec<u8>, TokioExecutor>, native_retry: bool) -> Self {
        Self {
            consumer,
            native_retry,
        }
    }

    /// Receives at most one unsettled delivery, or returns `None` on timeout.
    pub async fn receive(&mut self, wait: Duration) -> Result<Option<HeldMessage<'_>>, Error> {
        match timeout(wait, self.consumer.next()).await {
            Err(_) => Ok(None),
            Ok(None) => Err(Error::Closed),
            Ok(Some(Err(_))) => Err(Error::Broker),
            Ok(Some(Ok(message))) => Ok(Some(HeldMessage {
                consumer: &mut self.consumer,
                message,
                native_retry: self.native_retry,
            })),
        }
    }

    /// Detaches the receiver without deleting its subscription.
    pub async fn close(mut self) -> Result<(), Error> {
        timeout(OPERATION_TIMEOUT, self.consumer.close())
            .await
            .map_err(|_| Error::Broker)?
            .map_err(|_| Error::Broker)
    }
}

/// A delivery tied to the consumer that issued it. Dropping it does not ACK.
pub struct HeldMessage<'a> {
    consumer: &'a mut Consumer<Vec<u8>, TokioExecutor>,
    message: Message<Vec<u8>>,
    native_retry: bool,
}

impl HeldMessage<'_> {
    /// Topic supplied by the Pulsar client for this delivery, not an envelope header.
    pub fn topic(&self) -> &str {
        &self.message.topic
    }

    /// Position of the original broker message, unchanged by native redelivery.
    pub fn message_id(&self) -> ReplayMessageId {
        ReplayMessageId::from_broker(self.message.message_id())
    }

    /// Native key string as stored on the message. External producers may send
    /// encoded byte keys; this string is not application authority.
    pub fn partition_key(&self) -> Option<&str> {
        self.message.metadata().partition_key.as_deref()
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

    /// Queues targeted redelivery of the original non-batched message on a
    /// Shared or Key_Shared subscription. No ACK or republish occurs. Success
    /// means the client queued the command; only receiving again proves redelivery.
    pub async fn retry(self) -> Result<(), Error> {
        if !self.native_retry {
            return Err(Error::Invalid("native retry requires Shared or Key_Shared"));
        }
        if self.message.message_id.batch_size.is_some() || self.message_id().batch_index.is_some() {
            return Err(Error::Invalid("native retry requires an unbatched message"));
        }
        timeout(OPERATION_TIMEOUT, self.consumer.nack(&self.message))
            .await
            .map_err(|_| Error::Broker)?
            .map_err(|_| Error::Broker)
    }
}
