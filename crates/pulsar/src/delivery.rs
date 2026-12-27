use std::time::Duration;

use futures_util::StreamExt;
use pulsar::{Consumer, TokioExecutor, consumer::Message};
use raddle::wire::{Envelope, WireError};
use tokio::time::timeout;

use crate::connection::OPERATION_TIMEOUT;
use crate::{Error, NativeDelivery, NativeSchema, ReplayMessageId, native};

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
    pub(crate) message: Message<Vec<u8>>,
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

    pub(crate) fn subscription(&self) -> &str {
        self.consumer.subscription()
    }

    pub(crate) fn publish_time_millis(&self) -> u64 {
        self.message.metadata().publish_time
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

    /// Returns bounded raw payload, native key, and schema metadata.
    pub fn native(&self) -> Result<NativeDelivery<'_>, WireError> {
        let payload = &self.message.payload.data;
        let metadata = self.message.metadata();
        let properties = &metadata.properties;
        if !native::bounded(
            payload,
            self.partition_key(),
            properties
                .iter()
                .map(|p| (p.key.as_str(), p.value.as_str())),
        ) || metadata
            .schema_version
            .as_ref()
            .is_some_and(|version| version.len() > 128)
        {
            return Err(WireError::Invalid("Pulsar native limits"));
        }
        Ok(NativeDelivery {
            payload,
            partition_key: self.partition_key(),
            partition_key_is_base64: metadata.partition_key_b64_encoded.unwrap_or(false),
            schema_version: metadata.schema_version.as_deref(),
            producer: &metadata.producer_name,
            properties,
        })
    }

    /// Resolves the schema at this message's version and broker-delivered topic.
    /// Returns `None` for untyped messages; does not substitute the latest schema.
    pub async fn native_schema(&mut self) -> Result<Option<NativeSchema>, Error> {
        let Some(version) = self
            .native()
            .map_err(|_| Error::Invalid("invalid native delivery"))?
            .schema_version
        else {
            return Ok(None);
        };
        let version = version.to_vec();
        let schema = timeout(
            OPERATION_TIMEOUT,
            self.consumer.get_schema(&self.message.topic, Some(version)),
        )
        .await
        .map_err(|_| Error::Broker)?
        .map_err(|_| Error::Broker)?;
        if schema
            .as_ref()
            .is_some_and(|schema| schema.schema_data.len() > native::MAX_SCHEMA_BYTES)
        {
            return Err(Error::Invalid("Pulsar native schema limit"));
        }
        Ok(schema)
    }

    /// Applies an explicit foreign-data mapper without settling the delivery.
    pub fn decode_with(
        &self,
        mapper: impl FnOnce(NativeDelivery<'_>) -> Result<Envelope, WireError>,
    ) -> Result<Envelope, WireError> {
        let envelope = mapper(self.native()?)?;
        envelope.validate(Default::default())?;
        Ok(envelope)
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
