use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use raddle::wire::{Envelope, EnvelopeLimits, EnvelopeMetadata, WireError, WireMessage};
use raddle_messaging::{BusError, ReceivingEndpoint};
use rdkafka::message::{Headers, Message, OwnedMessage};
use uuid::Uuid;

use crate::{Error, Received, Receiver, Topic, record_identity::RecordIdentity};

/// A configured topic-to-endpoint binding for records polled by a [`crate::Receiver`].
/// Native Raddle envelopes are the default; the record cannot select a mapping.
pub struct Listener {
    topic: Topic,
    endpoint: ReceivingEndpoint,
    mapping: Mapping,
}

type JsonDecoder = fn(&OwnedMessage, Option<&RecordIdentity>) -> Result<Envelope, WireError>;

enum Mapping {
    Native,
    RawJson {
        decode: JsonDecoder,
        durable: Option<DurableBinding>,
    },
}

struct DurableBinding {
    owner: Uuid,
    identity: RecordIdentity,
}

/// Refusal before or during admission to a configured listener.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ListenerError {
    /// The polled record is not from the bound topic.
    #[error("record does not belong to the configured Kafka listener topic")]
    Topic,
    /// Durable identity is scoped to the receiver bound at configuration time.
    #[error("record was not polled by the bound durable Kafka receiver")]
    Receiver,
    /// The record exceeded the receiver's native bounds.
    #[error("Kafka listener record refused")]
    Record(#[source] Error),
    /// The configured ingress format did not yield a valid application message.
    #[error("Kafka listener could not decode the record in its configured format")]
    Decode(#[source] WireError),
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
            mapping: Mapping::Native,
        }
    }

    /// Opts this topic into bare JSON for the application's registered inline
    /// handler `M`. Serde's implementation on `M` defines its JSON shape.
    /// This mode generates a fresh identity for each mapping; it does not
    /// provide durable inbox identity on broker redelivery.
    pub fn with_raw_json<M: WireMessage>(mut self) -> Result<Self, BusError> {
        self.endpoint.require_inline_handler::<M>()?;
        self.mapping = Mapping::RawJson {
            decode: raw_json::<M>,
            durable: None,
        };
        Ok(self)
    }

    /// Maps bare JSON to `M` before committing it to the bound durable inbox.
    /// Register `M` on the matching `DurableEndpoint` worker. `broker` is a
    /// stable application-owned name for this receiver's broker, not its address.
    /// Rebind after reconnecting with the same name, trusted tenant and group.
    /// A live-tail receiver has a temporary group and cannot use this mode.
    pub fn with_durable_raw_json<M: WireMessage>(
        mut self,
        receiver: &Receiver,
        broker: &str,
    ) -> Result<Self, BusError> {
        let origin = self.endpoint.require_durable()?;
        if broker.trim().is_empty() || !crate::consumer_config::identifier(broker) {
            return Err(BusError::Invalid("invalid durable Kafka broker name"));
        }
        let (owner, group) = receiver.durable_binding().ok_or(BusError::Invalid(
            "durable Kafka mapping requires a stable group",
        ))?;
        self.mapping = Mapping::RawJson {
            decode: raw_json::<M>,
            durable: Some(DurableBinding {
                owner,
                identity: RecordIdentity::new(broker, origin.tenant(), group),
            }),
        };
        Ok(self)
    }

    /// Applies the configured format and dispatches through the bound endpoint.
    /// This never settles the Kafka record. Complete it after successful handling
    /// or custody; on failure it remains an unfinished offset barrier.
    pub async fn dispatch(&self, record: &Received) -> Result<(), ListenerError> {
        let message = record.message();
        if message.topic() != self.topic.as_str() {
            return Err(ListenerError::Topic);
        }
        record.validate().map_err(ListenerError::Record)?;
        let envelope = match &self.mapping {
            Mapping::Native => payload(message)
                .and_then(|bytes| Envelope::from_slice(bytes, EnvelopeLimits::default())),
            Mapping::RawJson { decode, durable } => {
                let identity = match durable {
                    Some(binding) if record.belongs_to(binding.owner) => Some(&binding.identity),
                    Some(_) => return Err(ListenerError::Receiver),
                    None => None,
                };
                decode(message, identity)
            }
        }
        .map_err(ListenerError::Decode)?;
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

fn raw_json<M: WireMessage>(
    message: &OwnedMessage,
    identity: Option<&RecordIdentity>,
) -> Result<Envelope, WireError> {
    let body: M = serde_json::from_slice(payload(message)?)?;
    let created_at = match message.timestamp().to_millis() {
        Some(millis) => DateTime::from_timestamp_millis(millis)
            .ok_or(WireError::Invalid("Kafka timestamp out of range"))?,
        // The inbox compares canonical bytes on redelivery. Its timestamp
        // cannot depend on when a timestamp-less durable record is read.
        None if identity.is_some() => DateTime::UNIX_EPOCH,
        None => Utc::now(),
    };
    // Kafka allows duplicates and nulls; keep the last value per name, and omit
    // nulls because the canonical application header map holds strings.
    let headers = message.headers().into_iter().flat_map(Headers::iter);
    let last_values: BTreeMap<_, _> = headers
        .filter(|header| !RESERVED_HEADERS.contains(&header.key))
        .map(|header| (header.key, header.value))
        .collect();
    let headers = last_values
        .into_iter()
        .filter_map(|(key, value)| {
            value.map(|bytes| (key.to_owned(), String::from_utf8_lossy(bytes).into_owned()))
        })
        .collect();

    let body = serde_json::to_value(body)?;
    let id = match identity {
        Some(identity) => identity.id_for(message.topic(), message.partition(), message.offset()),
        None => Uuid::new_v4(),
    };
    Envelope::from_parts(
        EnvelopeMetadata {
            id,
            contract: M::NAME.to_owned(),
            version: M::VERSION,
            created_at,
            correlation_id: None,
            causation_id: None,
            headers,
        },
        body,
        EnvelopeLimits::default(),
    )
}

// Wolverine V6.62.0 EnvelopeSerializer.ReservedHeaderKeys plus Raddle's
// tenant spelling. These are never copied into raw JSON application headers.
const RESERVED_HEADERS: &[&str] = &[
    "source",
    "message-type",
    "reply-uri",
    "content-type",
    "correlation-id",
    "saga-id",
    "conversation-id",
    "destination",
    "accepted-content-types",
    "id",
    "parent-id",
    "group-id",
    "deduplication-id",
    "reply-requested",
    "ack-requested",
    "is-response",
    "time-to-send",
    "keep-until",
    "attempts",
    "deliver-by",
    "tenant-id",
    "tenant",
    "topic-name",
    "user-name",
    "partition-key",
];

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use rdkafka::message::{Header, OwnedHeaders, Timestamp};
    use serde::{Deserialize, Serialize};

    #[derive(Deserialize, Serialize)]
    struct Order(u32);

    impl WireMessage for Order {
        const NAME: &'static str = "orders";
        const VERSION: u32 = 1;
    }

    #[test]
    fn durable_record_without_timestamp_keeps_canonical_bytes_on_remapping() {
        let spoofed_id = Uuid::new_v4().to_string();
        let headers = OwnedHeaders::new().insert(Header {
            key: "id",
            value: Some(spoofed_id.as_str()),
        });
        let message = OwnedMessage::new(
            Some(b"47".to_vec()),
            None,
            "orders".into(),
            Timestamp::NotAvailable,
            0,
            7,
            Some(headers),
        );
        let identity = RecordIdentity::new("kafka", "customer", "group");
        let first = raw_json::<Order>(&message, Some(&identity)).unwrap();
        let redelivered = raw_json::<Order>(&message, Some(&identity)).unwrap();
        assert_eq!(first.created_at(), DateTime::UNIX_EPOCH);
        assert_ne!(first.id().to_string(), spoofed_id);
        assert!(!first.headers().contains_key("id"));
        assert_eq!(first.to_vec().unwrap(), redelivered.to_vec().unwrap());
    }
}
