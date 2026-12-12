//! Opt-in Wolverine V6.62.0 Apache Kafka wire adapter and bidirectional peer
//! harness entrypoint (`feature = "wolverine-interop"`).
//!
//! Native Raddle Kafka framing, offset barriers, and retry-tier formats remain
//! unchanged. Kafka retry topics (`raddle-retry-state` vs Wolverine
//! `wolverine-kafka-retry-*`) are never shared. Malformed records are refused
//! without advancing Raddle's offset barrier.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use chrono::{DateTime, Utc};
use raddle::transport::{Transport, TransportError};
use raddle::wire::Envelope;
use raddle_serialization::wolverine::identity::kafka_record_identity;
use raddle_serialization::wolverine::metadata::{
    DuplicateHeaderPolicy, PROTOCOL_VERSION_KEY, PROTOCOL_VERSION_VALUE, WireTimestampMode,
    WolverineMetadata, is_reserved_binary_header, truncate_exception_stack,
};
use raddle_serialization::wolverine::uri::WolverineEndpointUri;
use raddle_serialization::wolverine::{
    WolverineControlKind, WolverineDecoded, WolverineEndpointBinding, WolverineError,
};
use rdkafka::message::{Headers, Message, OwnedMessage};
use uuid::Uuid;

use crate::{Error, Failure, Header, Limits, Publication, Publisher, Received, Receiver, Record};

/// Minimum recommended Kafka header budget for Wolverine V6.62.0 interop
/// (20 base headers + protocol version + DLQ/custom headers).
pub const INTEROP_MAX_HEADERS: usize = 64;

/// Additional reserved broker header keys rejected if carrying a null Kafka
/// header value on the Wolverine interop profile.
const EXTRA_RESERVED_KEYS: &[&str] = &[
    "sent-at",
    PROTOCOL_VERSION_KEY,
    "exception-type",
    "exception-message",
    "exception-stack",
    "failed-at",
    "original-destination",
    "original-partition",
    "original-offset",
    "failure-group",
    "failure-title",
];

/// Returns Kafka [`Limits`] with `max_headers` raised to [`INTEROP_MAX_HEADERS`].
pub fn interop_limits() -> Limits {
    Limits {
        max_headers: INTEROP_MAX_HEADERS,
        ..Limits::default()
    }
}

/// Owned Kafka record prepared for [`Publisher::publish_record`].
#[derive(Clone, Debug)]
pub struct WolverineKafkaOwnedRecord {
    /// Optional UTF-8 record key.
    pub key: Option<Vec<u8>>,
    /// Raw serialized payload bytes (`None` represents a true Kafka tombstone).
    pub value: Option<Vec<u8>>,
    /// Strictly non-null UTF-8 Kafka headers.
    pub headers: Vec<Header>,
}

impl WolverineKafkaOwnedRecord {
    /// Borrows this owned record as a [`Record`] for [`Publisher::publish_record`].
    pub fn as_record(&self) -> Record<'_> {
        match &self.value {
            Some(bytes) => Record::value(self.key.as_deref(), bytes, &self.headers),
            None => Record::tombstone(self.key.as_deref().unwrap_or(&[]), &self.headers),
        }
    }
}

/// Deterministic `KafkaRecordIdentity` UUIDv5 scope (`04c92654-fb88-491a-a00f-3935b5dc8935`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WolverineKafkaIdentityScope {
    /// Broker protocol/name (default `"kafka"`).
    pub broker: String,
    /// Optional configured tenant identifier (never read from untrusted headers).
    pub tenant_id: Option<String>,
    /// Configured Kafka consumer group identifier.
    pub group_id: String,
}

impl WolverineKafkaIdentityScope {
    /// Derives the exact Wolverine V6.62.0 `KafkaRecordIdentity` UUIDv5 for
    /// `(topic, partition, offset)`.
    pub fn derive(&self, topic: &str, partition: i32, offset: i64) -> Uuid {
        kafka_record_identity(
            &self.broker,
            self.tenant_id.as_deref(),
            &self.group_id,
            topic,
            partition,
            offset,
        )
    }
}

/// Broker-assigned Kafka record coordinates, kept strictly separate from
/// logical envelope identity.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WolverineKafkaCoordinates {
    /// Physical Kafka topic name.
    pub topic: String,
    /// Zero-based partition number.
    pub partition: i32,
    /// Broker-assigned log offset.
    pub offset: i64,
}

/// Decoded Wolverine Kafka record paired with its broker coordinates and UTF-8 key.
#[derive(Clone, Debug)]
pub struct WolverineKafkaDelivery {
    /// Physical broker custody coordinates.
    pub coordinates: WolverineKafkaCoordinates,
    /// Optional UTF-8 record key.
    pub key: Option<String>,
    /// Decoded Wolverine wire disposition (including `KafkaTombstone` and `Ping`).
    pub decoded: WolverineDecoded,
}

/// Bidirectional Wolverine V6.62.0 Kafka wire codec matching
/// `KafkaEnvelopeMapper.cs` (`9f67cca0`).
#[derive(Clone)]
pub struct WolverineKafkaCodec {
    binding: Arc<WolverineEndpointBinding>,
}

impl WolverineKafkaCodec {
    /// Constructs a codec around an explicit [`WolverineEndpointBinding`].
    pub fn new(binding: Arc<WolverineEndpointBinding>) -> Self {
        Self { binding }
    }

    /// Borrows the underlying endpoint binding.
    pub fn binding(&self) -> &WolverineEndpointBinding {
        &self.binding
    }

    /// Encodes a validated canonical envelope and Wolverine metadata sidecar
    /// into a Kafka value record with UTF-8 key and strictly non-null UTF-8
    /// headers (custom headers first, mapped Wolverine headers next,
    /// `wolverine-protocol-version = "1.0"` last without duplicates).
    pub fn encode(
        &self,
        envelope: &Envelope,
        meta: &WolverineMetadata,
        key_override: Option<&str>,
    ) -> Result<WolverineKafkaOwnedRecord, WolverineError> {
        let (wire_type, media, body) = self.binding.encode_wire_parts(envelope, meta, None)?;

        let mut out_meta = meta.clone();
        if out_meta.correlation_id.is_none() {
            out_meta.correlation_id = envelope.correlation_id().map(|id| id.to_string());
        }
        if out_meta.parent_id.is_none() {
            out_meta.parent_id = envelope.causation_id().map(|id| id.to_string());
        }
        out_meta.id = Some(envelope.id());
        out_meta.sent_at = Some(envelope.created_at());
        out_meta.message_type = Some(wire_type);
        out_meta.content_type = Some(media);
        if out_meta.accepted_content_types.is_empty() {
            out_meta
                .accepted_content_types
                .push("application/json".to_owned());
        }
        if let Some(dispatch) = envelope.dispatch() {
            if let Some(group) = dispatch.group() {
                out_meta.group_id = Some(group.as_str().to_owned());
            }
            if let Some(partition_key) = dispatch.partition_key() {
                out_meta.partition_key = Some(partition_key.to_owned());
            }
        }

        let key = key_override
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .or_else(|| out_meta.partition_key.clone().filter(|s| !s.is_empty()))
            .or_else(|| out_meta.group_id.clone().filter(|s| !s.is_empty()))
            .unwrap_or_else(|| envelope.id().to_string());

        // Emit non-reserved headers first, mapped Wolverine headers next, and
        // wolverine-protocol-version last with zero duplicates or null values.
        let all_headers = out_meta.to_broker_headers(false)?;
        let mut custom = Vec::new();
        let mut mapped = Vec::new();
        let mut seen = BTreeSet::new();
        for (name, value) in all_headers {
            if name == PROTOCOL_VERSION_KEY || !seen.insert(name.clone()) {
                continue;
            }
            if is_reserved_kafka_key(&name) {
                mapped.push((name, value));
            } else {
                custom.push((name, value));
            }
        }

        let mut headers = Vec::with_capacity(custom.len() + mapped.len() + 1);
        for (name, value) in custom.into_iter().chain(mapped) {
            headers.push(
                Header::try_new(name, Some(value.into_bytes()))
                    .map_err(|_| WolverineError::Limits)?,
            );
        }
        headers.push(
            Header::try_new(
                PROTOCOL_VERSION_KEY,
                Some(PROTOCOL_VERSION_VALUE.as_bytes().to_vec()),
            )
            .map_err(|_| WolverineError::Limits)?,
        );

        Ok(WolverineKafkaOwnedRecord {
            key: Some(key.into_bytes()),
            value: Some(body),
            headers,
        })
    }

    /// Encodes a true Kafka tombstone record (`value = None`) with a UTF-8 key
    /// and strictly non-null UTF-8 headers.
    pub fn encode_tombstone(
        &self,
        key: &str,
        extra_headers: &[(String, String)],
    ) -> Result<WolverineKafkaOwnedRecord, WolverineError> {
        let mut headers = Vec::with_capacity(extra_headers.len());
        for (name, value) in extra_headers {
            if name.is_empty() {
                return Err(WolverineError::Malformed);
            }
            headers.push(
                Header::try_new(name.clone(), Some(value.as_bytes().to_vec()))
                    .map_err(|_| WolverineError::Limits)?,
            );
        }
        Ok(WolverineKafkaOwnedRecord {
            key: Some(key.as_bytes().to_vec()),
            value: None,
            headers,
        })
    }

    /// Decodes raw Kafka record parts under Wolverine V6.62.0 interop rules:
    ///
    /// - Refuses non-UTF-8 keys on the interop profile.
    /// - Recognizes Wolverine liveness probes (`Key = "ping"`, `Value = "ping"`,
    ///   empty headers) as [`WolverineControlKind::Ping`].
    /// - Folds duplicate headers last-wins; refuses null (`None`) values on any
    ///   reserved Wolverine header key and safely skips null non-reserved headers.
    /// - Returns [`WolverineControlKind::KafkaTombstone`] when `value.is_none()`.
    /// - Optionally derives deterministic `KafkaRecordIdentity` UUIDv5 when `id`
    ///   is absent.
    #[allow(clippy::too_many_arguments)]
    pub fn decode_parts(
        &self,
        topic: &str,
        partition: i32,
        offset: i64,
        key: Option<&[u8]>,
        value: Option<&[u8]>,
        raw_headers: &[(&str, Option<&[u8]>)],
        fallback_sent_at: Option<DateTime<Utc>>,
        identity_scope: Option<&WolverineKafkaIdentityScope>,
    ) -> Result<WolverineKafkaDelivery, WolverineError> {
        let coordinates = WolverineKafkaCoordinates {
            topic: topic.to_owned(),
            partition,
            offset,
        };
        let utf8_key = match key {
            Some(bytes) => {
                let text = std::str::from_utf8(bytes).map_err(|_| WolverineError::Malformed)?;
                Some(text.to_owned())
            }
            None => None,
        };

        if utf8_key.as_deref() == Some("ping") && value == Some(b"ping") && raw_headers.is_empty() {
            return Ok(WolverineKafkaDelivery {
                coordinates,
                key: utf8_key,
                decoded: WolverineDecoded::Control {
                    kind: WolverineControlKind::Ping,
                    metadata: WolverineMetadata::default(),
                },
            });
        }

        // Last-wins header folding matching Confluent.Kafka TryGetLastBytes.
        let mut folded: BTreeMap<&str, Option<&[u8]>> = BTreeMap::new();
        for &(name, val) in raw_headers {
            if name.is_empty() {
                return Err(WolverineError::Malformed);
            }
            folded.insert(name, val);
        }

        let mut pairs: Vec<(&str, &str)> = Vec::with_capacity(folded.len());
        for (name, val) in folded {
            match val {
                None => {
                    if is_reserved_kafka_key(name) {
                        return Err(WolverineError::Malformed);
                    }
                }
                Some(bytes) => {
                    let text = std::str::from_utf8(bytes).map_err(|_| WolverineError::Malformed)?;
                    pairs.push((name, text));
                }
            }
        }

        let meta = WolverineMetadata::from_wire_headers(
            pairs,
            WireTimestampMode::Broker,
            DuplicateHeaderPolicy::LastWins,
            self.binding.limits(),
        )?;

        let Some(payload) = value else {
            return Ok(WolverineKafkaDelivery {
                coordinates,
                key: utf8_key,
                decoded: self.binding.decode_kafka_tombstone(meta),
            });
        };

        let fallback_id = identity_scope.map(|scope| scope.derive(topic, partition, offset));
        let decoded =
            self.binding
                .decode_wire_parts(meta, None, payload, fallback_id, fallback_sent_at)?;

        Ok(WolverineKafkaDelivery {
            coordinates,
            key: utf8_key,
            decoded,
        })
    }

    /// Decodes an `rdkafka` [`OwnedMessage`] without altering any offset state.
    pub fn decode_message(
        &self,
        message: &OwnedMessage,
        identity_scope: Option<&WolverineKafkaIdentityScope>,
    ) -> Result<WolverineKafkaDelivery, WolverineError> {
        let mut raw_headers: Vec<(&str, Option<&[u8]>)> = Vec::new();
        if let Some(headers) = message.headers() {
            for header in headers.iter() {
                raw_headers.push((header.key, header.value));
            }
        }
        let fallback_sent_at = message
            .timestamp()
            .to_millis()
            .and_then(DateTime::from_timestamp_millis);
        self.decode_parts(
            message.topic(),
            message.partition(),
            message.offset(),
            message.key(),
            message.payload(),
            &raw_headers,
            fallback_sent_at,
            identity_scope,
        )
    }

    /// Validates receiver bounds on `received` and decodes it without advancing
    /// the Kafka offset barrier.
    pub fn decode_received(
        &self,
        received: &Received,
        identity_scope: Option<&WolverineKafkaIdentityScope>,
    ) -> Result<WolverineKafkaDelivery, WolverineError> {
        received.validate().map_err(|_| WolverineError::Limits)?;
        self.decode_message(received.message(), identity_scope)
    }

    /// Builds a Wolverine-compatible Kafka DLQ record preserving non-null
    /// original headers while stamping flat `DeadLetterQueueConstants.*` headers
    /// with `original-destination = "{protocol}://topic/{topic}"`.
    pub fn encode_dead_letter(
        &self,
        original: &OwnedMessage,
        failure: Failure<'_>,
        protocol: &str,
    ) -> Result<WolverineKafkaOwnedRecord, WolverineError> {
        if protocol.is_empty()
            || failure.attempts == 0
            || failure.exception_type.is_empty()
            || failure.exception_type.len() > 1024
            || failure.message.len() > 8192
        {
            return Err(WolverineError::Malformed);
        }

        let destination = WolverineEndpointUri::KafkaTopic {
            protocol: protocol.to_owned(),
            topic: original.topic().to_owned(),
        }
        .to_string();

        let dlq_override_keys = [
            "exception-type",
            "exception-message",
            "exception-stack",
            "failed-at",
            "original-destination",
            "original-partition",
            "original-offset",
            "attempts",
            PROTOCOL_VERSION_KEY,
        ];

        let mut headers = Vec::new();
        if let Some(existing) = original.headers() {
            for header in existing.iter() {
                if dlq_override_keys.contains(&header.key) {
                    continue;
                }
                if let Some(bytes) = header.value {
                    headers.push(
                        Header::try_new(header.key, Some(bytes.to_vec()))
                            .map_err(|_| WolverineError::Limits)?,
                    );
                }
            }
        }

        for (name, value) in [
            ("exception-type", failure.exception_type.to_owned()),
            ("exception-message", failure.message.to_owned()),
            ("exception-stack", truncate_exception_stack(failure.stack)),
            (
                "failed-at",
                failure.failed_at.timestamp_millis().to_string(),
            ),
            ("original-destination", destination),
            ("original-partition", original.partition().to_string()),
            ("original-offset", original.offset().to_string()),
            ("attempts", failure.attempts.to_string()),
            (PROTOCOL_VERSION_KEY, PROTOCOL_VERSION_VALUE.to_owned()),
        ] {
            headers.push(
                Header::try_new(name, Some(value.into_bytes()))
                    .map_err(|_| WolverineError::Limits)?,
            );
        }

        Ok(WolverineKafkaOwnedRecord {
            key: original.key().map(<[u8]>::to_vec),
            value: original.payload().map(<[u8]>::to_vec),
            headers,
        })
    }

    /// Validates `meta.reply_uri` against the deny-by-default allowlist and
    /// returns the concrete Kafka reply topic name.
    pub fn validate_reply_topic(&self, meta: &WolverineMetadata) -> Result<String, WolverineError> {
        let raw = meta
            .reply_uri
            .as_deref()
            .ok_or(WolverineError::UnallowlistedReplyUri)?;
        match self.binding.validate_reply_uri(raw)? {
            WolverineEndpointUri::KafkaTopic { topic, .. } => Ok(topic),
            _ => Err(WolverineError::UnallowlistedReplyUri),
        }
    }
}

/// One-way MessageBus transport for routes that explicitly use Wolverine Kafka records.
/// Success requires the native delivery report, not just producer admission.
pub struct WolverinePublisher {
    publisher: Arc<Publisher>,
    codec: WolverineKafkaCodec,
}

impl WolverinePublisher {
    /// Use the publisher's configured route aliases with this endpoint binding.
    pub fn new(publisher: Arc<Publisher>, codec: WolverineKafkaCodec) -> Self {
        Self { publisher, codec }
    }
}

impl Transport for WolverinePublisher {
    async fn publish(&self, destination: &str, envelope: &Envelope) -> Result<(), TransportError> {
        // The one-way record cannot carry a native ReplyHub return path.
        // Inspect the original before the codec can filter application headers.
        if [
            "raddle-reply-to",
            "raddle-request-token",
            "raddle-reply-mode",
        ]
        .iter()
        .any(|key| envelope.headers().contains_key(*key))
        {
            return Err(TransportError::Rejected);
        }
        let record = self
            .codec
            .encode(envelope, &WolverineMetadata::default(), None)
            .map_err(|_| TransportError::Rejected)?;
        match self
            .publisher
            .publish_record(destination, record.as_record())
            .await
        {
            Ok(_) => Ok(()),
            Err(Error::Configuration | Error::Rejected) => Err(TransportError::Rejected),
            Err(_) => Err(TransportError::Transient),
        }
    }
}

/// Bidirectional Kafka peer harness entrypoint matching
/// `Phase2.Brokers.Core --profile kafka`.
pub struct WolverineKafkaPeer {
    codec: WolverineKafkaCodec,
    identity_scope: Option<WolverineKafkaIdentityScope>,
}

impl WolverineKafkaPeer {
    /// Creates a peer harness around `codec` and optional durable UUIDv5 scope.
    pub fn new(
        codec: WolverineKafkaCodec,
        identity_scope: Option<WolverineKafkaIdentityScope>,
    ) -> Self {
        Self {
            codec,
            identity_scope,
        }
    }

    /// Borrows the underlying Kafka Wolverine codec.
    pub fn codec(&self) -> &WolverineKafkaCodec {
        &self.codec
    }

    /// Encodes and publishes one Wolverine record to a configured route alias.
    pub async fn publish(
        &self,
        publisher: &Publisher,
        destination: &str,
        envelope: &Envelope,
        meta: &WolverineMetadata,
        key_override: Option<&str>,
    ) -> Result<Publication, Error> {
        let owned = self
            .codec
            .encode(envelope, meta, key_override)
            .map_err(|_| Error::Rejected)?;
        publisher
            .publish_record(destination, owned.as_record())
            .await
    }

    /// Encodes and publishes a true Kafka tombstone record (`value = None`).
    pub async fn publish_tombstone(
        &self,
        publisher: &Publisher,
        destination: &str,
        key: &str,
        extra_headers: &[(String, String)],
    ) -> Result<Publication, Error> {
        let owned = self
            .codec
            .encode_tombstone(key, extra_headers)
            .map_err(|_| Error::Rejected)?;
        publisher
            .publish_record(destination, owned.as_record())
            .await
    }

    /// Polls at most one record and decodes it without advancing the Kafka
    /// offset barrier. On decode failure, returns `Err((received, err))` so
    /// the caller preserves the offset barrier (never auto-committing poison).
    pub async fn receive_one(
        &self,
        receiver: &mut Receiver,
    ) -> Result<Option<Result<(Received, WolverineKafkaDelivery), (Received, WolverineError)>>, Error>
    {
        let Some(received) = receiver.receive().await? else {
            return Ok(None);
        };
        match self
            .codec
            .decode_received(&received, self.identity_scope.as_ref())
        {
            Ok(delivery) => Ok(Some(Ok((received, delivery)))),
            Err(err) => Ok(Some(Err((received, err)))),
        }
    }

    /// Produces a Wolverine-formatted DLQ copy to `dlq_destination` without
    /// auto-committing the original record (caller commits after broker receipt).
    pub async fn publish_dead_letter(
        &self,
        publisher: &Publisher,
        dlq_destination: &str,
        original: &Received,
        failure: Failure<'_>,
        protocol: &str,
    ) -> Result<Publication, Error> {
        let owned = self
            .codec
            .encode_dead_letter(original.message(), failure, protocol)
            .map_err(|_| Error::Rejected)?;
        publisher
            .publish_record(dlq_destination, owned.as_record())
            .await
    }
}

fn is_reserved_kafka_key(key: &str) -> bool {
    is_reserved_binary_header(key) || EXTRA_RESERVED_KEYS.contains(&key)
}
