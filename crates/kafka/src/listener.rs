use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use raddle::wire::{Envelope, EnvelopeLimits, EnvelopeMetadata, WireError, WireMessage};
use raddle_messaging::{BusError, ReceivingEndpoint};
use rdkafka::message::{Headers, Message, OwnedMessage};
use uuid::Uuid;

use crate::json_headers::{RESERVED_HEADERS, v7_headers};
use crate::{Error, Received, Topic};

/// A configured topic-to-endpoint binding for records polled by a [`crate::Receiver`].
/// Native Raddle envelopes are the default; the record cannot select a mapping.
pub struct Listener {
    topic: Topic,
    endpoint: ReceivingEndpoint,
    decode: fn(&OwnedMessage) -> Result<Envelope, WireError>,
}

/// Refusal before or during admission to a configured listener.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ListenerError {
    /// The polled record is not from the bound topic.
    #[error("record does not belong to the configured Kafka listener topic")]
    Topic,
    /// The record exceeded the receiver's native bounds.
    #[error("Kafka listener record refused")]
    Record(#[source] Error),
    /// The configured ingress format did not yield a valid application message.
    #[error("Kafka listener could not decode the record in its configured format")]
    Decode(#[source] WireError),
    /// The configured foreign JSON codec or header policy refused the record.
    #[cfg(feature = "raw-json")]
    #[error("Kafka listener could not map the foreign JSON record")]
    Mapping(#[source] raddle_serialization::Error),
    /// Normal endpoint dispatch failed.
    #[error("Kafka listener dispatch failed")]
    Dispatch(#[source] BusError),
}

impl Listener {
    /// Binds native envelope input to an existing receiving endpoint.
    pub fn new(topic: Topic, endpoint: ReceivingEndpoint) -> Self {
        Self {
            topic,
            endpoint,
            decode: |message| Envelope::from_slice(payload(message)?, EnvelopeLimits::default()),
        }
    }

    /// Opts this topic into bare JSON for the application's registered inline
    /// handler `M`. Serde's implementation on `M` defines its JSON shape.
    /// This mode generates a fresh identity for each mapping; it does not
    /// provide durable inbox identity on broker redelivery.
    pub fn with_raw_json<M: WireMessage>(mut self) -> Result<Self, BusError> {
        self.endpoint.require_inline_handler::<M>()?;
        self.decode = raw_json::<M, false>;
        Ok(self)
    }

    /// Like [`Self::with_raw_json`], with Wolverine V7 first-header semantics
    /// and the received UTF-8 key in `wolverine-kafka-record-key`. A first null
    /// suppresses the name. Neither headers nor the key authorize dispatch.
    pub fn with_wolverine_v7_raw_json<M: WireMessage>(mut self) -> Result<Self, BusError> {
        self.endpoint.require_inline_handler::<M>()?;
        self.decode = raw_json::<M, true>;
        Ok(self)
    }

    /// Applies the configured format and dispatches through the bound endpoint.
    /// This never settles the Kafka record. Complete it after successful handling
    /// or custody; on failure it remains an unfinished offset barrier.
    pub async fn dispatch(&self, record: &Received) -> Result<(), ListenerError> {
        self.dispatch_inner(record, false).await
    }

    /// Dispatch a caller-queued record only if its original assignment is still
    /// current locally. Keep polling the receiver to serve rebalance callbacks.
    /// This gates endpoint admission, not subsequent execution or settlement.
    /// Already-started effects may repeat; complete only on the owning receiver.
    pub async fn dispatch_current(&self, record: &Received) -> Result<(), ListenerError> {
        self.dispatch_inner(record, true).await
    }

    async fn dispatch_inner(
        &self,
        record: &Received,
        check_assignment: bool,
    ) -> Result<(), ListenerError> {
        let message = record.message();
        if message.topic() != self.topic.as_str() {
            return Err(ListenerError::Topic);
        }
        record.validate().map_err(ListenerError::Record)?;
        let envelope = (self.decode)(message).map_err(ListenerError::Decode)?;
        if check_assignment {
            record.check_assignment().map_err(ListenerError::Record)?;
        }
        self.endpoint
            .dispatch(envelope)
            .await
            .map_err(ListenerError::Dispatch)
    }
}

fn payload(message: &OwnedMessage) -> Result<&[u8], WireError> {
    message
        .payload()
        .ok_or(WireError::Invalid("Kafka record has no payload"))
}

fn raw_json<M: WireMessage, const V7: bool>(message: &OwnedMessage) -> Result<Envelope, WireError> {
    let body: M = serde_json::from_slice(payload(message)?)?;
    let created_at = match message.timestamp().to_millis() {
        Some(millis) => DateTime::from_timestamp_millis(millis)
            .ok_or(WireError::Invalid("Kafka timestamp out of range"))?,
        None => Utc::now(),
    };
    let headers = if V7 {
        v7_headers(message, None).map_err(|_| WireError::Invalid("Kafka key is not UTF-8"))?
    } else {
        let headers = message.headers().into_iter().flat_map(Headers::iter);
        let last_values: BTreeMap<_, _> = headers
            .filter(|header| !RESERVED_HEADERS.contains(&header.key))
            .map(|header| (header.key, header.value))
            .collect();
        last_values
            .into_iter()
            .filter_map(|(key, value)| {
                value.map(|bytes| (key.to_owned(), String::from_utf8_lossy(bytes).into_owned()))
            })
            .collect()
    };

    Envelope::from_parts(
        EnvelopeMetadata {
            id: Uuid::new_v4(),
            contract: M::NAME.to_owned(),
            version: M::VERSION,
            created_at,
            correlation_id: None,
            causation_id: None,
            headers,
        },
        serde_json::to_value(body)?,
        EnvelopeLimits::default(),
    )
}
