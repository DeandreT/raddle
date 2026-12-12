//! Opt-in Wolverine V6.62.0 RabbitMQ AMQP 0-9-1 wire adapter and bidirectional
//! peer harness entrypoint (`feature = "wolverine-interop"`).
//!
//! Native Raddle RabbitMQ framing, defaults, and custody boundaries remain
//! unchanged. Wire headers (`tenant-id`, `source`, `reply-uri`, `user-name`)
//! never confer authentication or tenant authority.

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use lapin::BasicProperties;
use lapin::types::{AMQPValue, FieldTable, LongString, ShortString};
use raddle::transport::{Transport, TransportError};
use raddle::wire::Envelope;
use raddle_serialization::wolverine::metadata::{
    DuplicateHeaderPolicy, PROTOCOL_VERSION_KEY, PROTOCOL_VERSION_VALUE, WireTimestampMode,
    WolverineMetadata, truncate_exception_stack,
};
use raddle_serialization::wolverine::uri::WolverineEndpointUri;
use raddle_serialization::wolverine::{WolverineDecoded, WolverineEndpointBinding, WolverineError};
use uuid::Uuid;

use crate::{
    Connection, DeadLetterFailure, DeadLetterReport, Error, HeldMessage, Publisher, Receiver,
    SystemReceiver, native,
};

/// Native AMQP 0-9-1 properties mapped directly by `RabbitMqEnvelopeMapper`
/// rather than duplicated inside the AMQP `Headers` table.
const NATIVE_AMQP_KEYS: &[&str] = &[
    "id",
    "correlation-id",
    "message-type",
    "content-type",
    "deliver-by",
];

/// Flat DLQ header keys replaced when stamping an `InteropFriendly` copy.
const DLQ_STAMP_KEYS: &[&str] = &[
    "exception-type",
    "exception-message",
    "exception-stack",
    "failed-at",
    "original-destination",
    "attempts",
    "reply-uri",
    PROTOCOL_VERSION_KEY,
];

/// Encoded Wolverine V6.62.0 RabbitMQ wire frame (raw payload bytes + AMQP
/// `BasicProperties`).
#[derive(Clone, Debug)]
pub struct WolverineRabbitMqFrame {
    /// Raw serialized payload bytes (never wrapped in a Raddle envelope).
    pub body: Vec<u8>,
    /// Native AMQP 0-9-1 properties and `LongString`-only header table.
    pub properties: BasicProperties,
}

/// First entry parsed from RabbitMQ's native `x-death` header array.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RabbitMqXDeath {
    /// Source queue recorded by RabbitMQ's dead-letter exchange.
    pub queue: Option<String>,
    /// Native RabbitMQ rejection reason (e.g. `"rejected"`, `"expired"`).
    pub reason: Option<String>,
    /// Cumulative native dead-letter count.
    pub count: Option<i64>,
}

/// Decoded Wolverine delivery paired with its unsettled [`HeldMessage`] custody
/// handle and optional native `x-death[0]` metadata.
pub struct WolverineRabbitMqDelivery {
    /// Unsettled RabbitMQ receipt; caller settles explicitly after effects.
    pub held: HeldMessage,
    /// Decoded Wolverine wire disposition.
    pub decoded: WolverineDecoded,
    /// Optional first `x-death` entry when consumed from a native DLX queue.
    pub x_death: Option<RabbitMqXDeath>,
}

/// Bidirectional Wolverine V6.62.0 RabbitMQ wire codec matching
/// `RabbitMqEnvelopeMapper.cs` (`77c22272`).
#[derive(Clone)]
pub struct WolverineRabbitMqCodec {
    binding: Arc<WolverineEndpointBinding>,
    persistent: bool,
}

impl WolverineRabbitMqCodec {
    /// Constructs a codec with `delivery_mode = 2` (persistent) by default.
    pub fn new(binding: Arc<WolverineEndpointBinding>) -> Self {
        Self {
            binding,
            persistent: true,
        }
    }

    /// Selects AMQP `delivery_mode` (`true` -> `2`, `false` -> `1`).
    pub fn with_persistent(mut self, persistent: bool) -> Self {
        self.persistent = persistent;
        self
    }

    /// Borrows the underlying endpoint binding.
    pub fn binding(&self) -> &WolverineEndpointBinding {
        &self.binding
    }

    /// Encodes a validated canonical envelope and Wolverine metadata sidecar
    /// into raw payload bytes plus native AMQP `BasicProperties`.
    ///
    /// Populates the 5 native AMQP properties (`MessageId`, `CorrelationId`,
    /// `Type`/`kind`, `ContentType`, bounded `Expiration` in `1..=i32::MAX` ms)
    /// without duplicating them in `Headers`, emits only `LongString` values
    /// (never `AMQPValue::Void`), and never writes AMQP `ReplyTo`.
    pub fn encode(
        &self,
        envelope: &Envelope,
        meta: &WolverineMetadata,
        now: DateTime<Utc>,
    ) -> Result<WolverineRabbitMqFrame, WolverineError> {
        let (wire_type, media, body) = self.binding.encode_wire_parts(envelope, meta, None)?;

        let mut out_meta = meta.clone();
        out_meta.id = Some(envelope.id());
        out_meta.sent_at = Some(envelope.created_at());
        out_meta.message_type = Some(wire_type.clone());
        out_meta.content_type = Some(media.clone());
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

        let broker_headers = out_meta.to_broker_headers(true)?;
        let mut table = FieldTable::default();
        for (key, value) in broker_headers {
            if NATIVE_AMQP_KEYS.contains(&key.as_str()) {
                continue;
            }
            table.insert(
                ShortString::from(key),
                AMQPValue::LongString(LongString::from(value)),
            );
        }

        let mut properties = BasicProperties::default()
            .with_delivery_mode(if self.persistent { 2 } else { 1 })
            .with_content_type(media.into())
            .with_message_id(envelope.id().to_string().into())
            .with_type(wire_type.into())
            .with_headers(table);

        if let Some(correlation_id) = out_meta.correlation_id.as_deref().filter(|s| !s.is_empty()) {
            properties = properties.with_correlation_id(correlation_id.into());
        }

        if let Some(deliver_by) = out_meta.deliver_by {
            let remaining_ms = (deliver_by - now).num_milliseconds();
            if remaining_ms <= 0 || remaining_ms > i64::from(i32::MAX) {
                return Err(WolverineError::Projection);
            }
            properties = properties.with_expiration(remaining_ms.to_string().into());
        }

        if !native::within_interop_limits(&body, &properties) {
            return Err(WolverineError::Limits);
        }

        Ok(WolverineRabbitMqFrame { body, properties })
    }

    /// Decodes raw AMQP body bytes and `BasicProperties` into a
    /// [`WolverineDecoded`] disposition.
    ///
    /// Decodes `ShortString`, `LongString`, and `ByteArray` headers as strict
    /// UTF-8, safely ignores `AMQPValue::Void` and `x-death`, ignores incoming
    /// `Expiration` and AMQP `ReplyTo`, and overlays the 4 readable native AMQP
    /// properties (`MessageId`, `CorrelationId`, `Type`, `ContentType`).
    pub fn decode(
        &self,
        body: &[u8],
        properties: &BasicProperties,
        fallback_identity: Option<Uuid>,
        fallback_sent_at: Option<DateTime<Utc>>,
    ) -> Result<WolverineDecoded, WolverineError> {
        if !native::within_interop_limits(body, properties) {
            return Err(WolverineError::Limits);
        }

        let mut pairs: Vec<(String, String)> = Vec::new();
        if let Some(table) = properties.headers() {
            for (name, value) in table.inner() {
                let key = name.as_str();
                if key == "x-death" || key == "raddle-failure" {
                    continue;
                }
                if let Some(text) = decode_amqp_header_value(value)? {
                    pairs.push((key.to_owned(), text));
                }
            }
        }

        let mut meta = WolverineMetadata::from_wire_headers(
            pairs.iter().map(|(k, v)| (k.as_str(), v.as_str())),
            WireTimestampMode::Broker,
            DuplicateHeaderPolicy::LastWins,
            self.binding.limits(),
        )?;

        if let Some(raw_id) = properties.message_id().as_ref().map(ShortString::as_str)
            && !raw_id.is_empty()
        {
            if let Ok(parsed) = Uuid::parse_str(raw_id) {
                if !parsed.is_nil() {
                    meta.id = Some(parsed);
                }
            } else if fallback_identity.is_none() {
                return Err(WolverineError::Malformed);
            }
        }

        if let Some(corr) = properties
            .correlation_id()
            .as_ref()
            .map(ShortString::as_str)
            .filter(|s| !s.is_empty())
        {
            meta.correlation_id = Some(corr.to_owned());
        }

        if let Some(kind) = properties
            .kind()
            .as_ref()
            .map(ShortString::as_str)
            .filter(|s| !s.is_empty())
        {
            meta.message_type = Some(kind.to_owned());
        }

        let native_content_type = properties
            .content_type()
            .as_ref()
            .map(ShortString::as_str)
            .filter(|s| !s.is_empty());
        if let Some(ct) = native_content_type {
            meta.content_type = Some(ct.to_owned());
        }

        self.binding.decode_wire_parts(
            meta,
            native_content_type,
            body,
            fallback_identity,
            fallback_sent_at,
        )
    }

    /// Decodes an unsettled [`HeldMessage`] without settling it.
    pub fn decode_held(
        &self,
        held: &HeldMessage,
        fallback_identity: Option<Uuid>,
        fallback_sent_at: Option<DateTime<Utc>>,
    ) -> Result<WolverineDecoded, WolverineError> {
        let (body, properties) = held.native_interop().map_err(|_| WolverineError::Limits)?;
        self.decode(body, properties, fallback_identity, fallback_sent_at)
    }

    /// Builds an `InteropFriendly` Wolverine dead-letter frame from an original
    /// delivery, preserving AMQP `Type` (`kind`), `MessageId`, `CorrelationId`,
    /// `ContentType`, and existing non-failure headers while stamping flat
    /// `DeadLetterQueueConstants.*` headers (`original-destination =
    /// rabbitmq://queue/{source_queue}`) and stripping `Expiration`/`reply-uri`.
    pub fn encode_dead_letter(
        &self,
        original_body: &[u8],
        original_properties: &BasicProperties,
        source_queue: &str,
        failure: DeadLetterFailure<'_>,
    ) -> Result<WolverineRabbitMqFrame, WolverineError> {
        if source_queue.is_empty()
            || failure.exception_type.is_empty()
            || failure.exception_type.len() > 1024
            || failure.message.len() > 8192
            || failure.attempts == 0
        {
            return Err(WolverineError::Malformed);
        }

        let mut table = FieldTable::default();
        if let Some(existing) = original_properties.headers() {
            for (name, value) in existing.inner() {
                let key = name.as_str();
                if DLQ_STAMP_KEYS.contains(&key)
                    || NATIVE_AMQP_KEYS.contains(&key)
                    || matches!(value, AMQPValue::Void)
                {
                    continue;
                }
                table.insert(name.clone(), value.clone());
            }
        }

        let destination_uri = WolverineEndpointUri::RabbitMqQueue {
            queue: source_queue.to_owned(),
        }
        .to_string();
        let stack = truncate_exception_stack(failure.stack);
        for (key, value) in [
            (PROTOCOL_VERSION_KEY, PROTOCOL_VERSION_VALUE.to_owned()),
            ("exception-type", failure.exception_type.to_owned()),
            ("exception-message", failure.message.to_owned()),
            ("exception-stack", stack),
            ("failed-at", failure.failed_at_ms.to_string()),
            ("original-destination", destination_uri),
            ("attempts", failure.attempts.to_string()),
        ] {
            table.insert(
                ShortString::from(key),
                AMQPValue::LongString(LongString::from(value)),
            );
        }

        let mut properties = BasicProperties::default()
            .with_delivery_mode(2)
            .with_headers(table);
        if let Some(ct) = original_properties.content_type() {
            properties = properties.with_content_type(ct.clone());
        }
        if let Some(id) = original_properties.message_id() {
            properties = properties.with_message_id(id.clone());
        }
        if let Some(corr) = original_properties.correlation_id() {
            properties = properties.with_correlation_id(corr.clone());
        }
        if let Some(kind) = original_properties.kind() {
            properties = properties.with_type(kind.clone());
        }

        if !native::within_interop_limits(original_body, &properties) {
            return Err(WolverineError::Limits);
        }

        Ok(WolverineRabbitMqFrame {
            body: original_body.to_vec(),
            properties,
        })
    }

    /// Validates `meta.reply_uri` against the binding's deny-by-default
    /// `ReplyUriAllowlist` and returns the concrete RabbitMQ reply queue name.
    pub fn validate_reply_queue(&self, meta: &WolverineMetadata) -> Result<String, WolverineError> {
        let raw = meta
            .reply_uri
            .as_deref()
            .ok_or(WolverineError::UnallowlistedReplyUri)?;
        match self.binding.validate_reply_uri(raw)? {
            WolverineEndpointUri::RabbitMqQueue { queue } => Ok(queue),
            _ => Err(WolverineError::UnallowlistedReplyUri),
        }
    }

    /// Parses the first RabbitMQ native `x-death[0]` entry when present.
    pub fn parse_x_death(properties: &BasicProperties) -> Option<RabbitMqXDeath> {
        let headers = properties.headers().as_ref()?;
        let AMQPValue::FieldArray(entries) = headers.inner().get(&ShortString::from("x-death"))?
        else {
            return None;
        };
        let AMQPValue::FieldTable(first) = entries.as_slice().first()? else {
            return None;
        };
        let queue = first
            .inner()
            .get(&ShortString::from("queue"))
            .and_then(|v| decode_amqp_header_value(v).ok().flatten());
        let reason = first
            .inner()
            .get(&ShortString::from("reason"))
            .and_then(|v| decode_amqp_header_value(v).ok().flatten());
        let count = first
            .inner()
            .get(&ShortString::from("count"))
            .and_then(|v| match v {
                AMQPValue::LongLongInt(n) => Some(*n),
                AMQPValue::LongInt(n) => Some(i64::from(*n)),
                AMQPValue::LongUInt(n) => Some(i64::from(*n)),
                AMQPValue::ShortInt(n) => Some(i64::from(*n)),
                AMQPValue::ShortUInt(n) => Some(i64::from(*n)),
                _ => None,
            });
        Some(RabbitMqXDeath {
            queue,
            reason,
            count,
        })
    }
}

/// Confirmed one-way Wolverine messages on the publisher's configured aliases.
/// Register this adapter as a remote MessageBus destination.
pub struct WolverinePublisher {
    publisher: Arc<Publisher>,
    codec: WolverineRabbitMqCodec,
}

impl WolverinePublisher {
    /// Uses mandatory routing and the supplied endpoint's wire contracts.
    pub fn new(publisher: Arc<Publisher>, codec: WolverineRabbitMqCodec) -> Self {
        Self { publisher, codec }
    }

    fn one_way_metadata(
        envelope: &Envelope,
        mut metadata: WolverineMetadata,
    ) -> Result<WolverineMetadata, TransportError> {
        // Check the original before the one-way codec discards native RPC headers.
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
        if metadata.correlation_id.is_none() {
            metadata.correlation_id = envelope.correlation_id().map(|id| id.to_string());
        }
        if metadata.parent_id.is_none() {
            metadata.parent_id = envelope.causation_id().map(|id| id.to_string());
        }
        Ok(metadata)
    }
}

impl Transport for WolverinePublisher {
    async fn publish(&self, destination: &str, envelope: &Envelope) -> Result<(), TransportError> {
        let metadata = Self::one_way_metadata(envelope, WolverineMetadata::default())?;
        let frame = self
            .codec
            .encode(envelope, &metadata, Utc::now())
            .map_err(|_| TransportError::Rejected)?;
        self.publisher
            .publish_wolverine_native(destination, None, true, &frame.body, &frame.properties)
            .await
    }
}

#[cfg(test)]
#[test]
fn one_way_headers_do_not_replace_typed_metadata_or_enable_rpc()
-> Result<(), Box<dyn std::error::Error>> {
    #[derive(serde::Serialize, serde::Deserialize)]
    struct Reading(u32);
    impl raddle::wire::WireMessage for Reading {
        const NAME: &'static str = "interop.reading";
        const VERSION: u32 = 1;
    }
    let plain = Envelope::encode(&Reading(1))?
        .with_header("correlation-id".into(), "loose".into())?
        .with_header("parent-id".into(), "loose".into())?;
    let project = WolverinePublisher::one_way_metadata;
    let absent = project(&plain, WolverineMetadata::default())?;
    assert!(absent.correlation_id.is_none() && absent.parent_id.is_none());
    let (correlation, parent) = (Uuid::new_v4(), Uuid::new_v4());
    let original = plain.correlated(correlation, parent)?;
    for key in [
        "raddle-reply-to",
        "raddle-request-token",
        "raddle-reply-mode",
    ] {
        let marked = original.clone().with_header(key.into(), "present".into())?;
        assert!(matches!(
            project(&marked, WolverineMetadata::default()),
            Err(TransportError::Rejected)
        ));
    }
    let a = project(
        &original,
        WolverineMetadata {
            correlation_id: Some("explicit".into()),
            ..Default::default()
        },
    )?;
    assert_eq!(a.correlation_id.as_deref(), Some("explicit"));
    assert_eq!(a.parent_id, Some(parent.to_string()));
    let b = project(
        &original,
        WolverineMetadata {
            parent_id: Some("explicit".into()),
            ..Default::default()
        },
    )?;
    assert_eq!(b.correlation_id, Some(correlation.to_string()));
    assert_eq!(b.parent_id.as_deref(), Some("explicit"));
    Ok(())
}

/// Bidirectional RabbitMQ peer harness entrypoint matching
/// `Phase2.Brokers.Core --profile rabbitmq`.
pub struct WolverineRabbitMqPeer {
    codec: WolverineRabbitMqCodec,
}

impl WolverineRabbitMqPeer {
    /// Creates a peer harness around a configured [`WolverineRabbitMqCodec`].
    pub fn new(codec: WolverineRabbitMqCodec) -> Self {
        Self { codec }
    }

    /// Borrows the underlying RabbitMQ Wolverine codec.
    pub fn codec(&self) -> &WolverineRabbitMqCodec {
        &self.codec
    }

    /// Opens a durable non-auto-delete reply queue (such as
    /// `wolverine.response.<node>`) safe for Wolverine `AutoProvision` peers.
    pub async fn open_reply_receiver(
        &self,
        connection: &Connection,
        queue_name: &str,
        prefetch: u16,
    ) -> Result<SystemReceiver, Error> {
        connection
            .wolverine_reply_receiver(queue_name, prefetch)
            .await
    }

    /// Encodes and publishes one Wolverine message to a configured route alias.
    /// `mandatory = false` is allowed only on non-default exchange routes.
    pub async fn publish(
        &self,
        publisher: &Publisher,
        destination: &str,
        topic: Option<&str>,
        mandatory: bool,
        envelope: &Envelope,
        meta: &WolverineMetadata,
    ) -> Result<(), TransportError> {
        let frame = self
            .codec
            .encode(envelope, meta, Utc::now())
            .map_err(|_| TransportError::Rejected)?;
        publisher
            .publish_wolverine_native(
                destination,
                topic,
                mandatory,
                &frame.body,
                &frame.properties,
            )
            .await
    }

    /// Receives at most one delivery and decodes it without settling it.
    /// Callers must commit local effects/custody before `delivery.held.complete()`.
    pub async fn receive_one(
        &self,
        receiver: &mut Receiver,
        wait: Duration,
        fallback_identity: Option<Uuid>,
    ) -> Result<Option<Result<WolverineRabbitMqDelivery, (HeldMessage, WolverineError)>>, Error>
    {
        let Some(held) = receiver.receive(wait).await? else {
            return Ok(None);
        };
        let x_death = held
            .native_interop()
            .ok()
            .and_then(|(_, props)| WolverineRabbitMqCodec::parse_x_death(props));
        match self.codec.decode_held(&held, fallback_identity, None) {
            Ok(decoded) => Ok(Some(Ok(WolverineRabbitMqDelivery {
                held,
                decoded,
                x_death,
            }))),
            Err(err) => Ok(Some(Err((held, err)))),
        }
    }

    /// Validates `request_meta.reply_uri` against the allowlist, builds a
    /// Wolverine response frame (`is-response = "true"`, `conversation-id =
    /// request_id`), and publishes it with mandatory confirms.
    pub async fn send_allowlisted_reply(
        &self,
        publisher: &Publisher,
        request_meta: &WolverineMetadata,
        request_id: Uuid,
        reply_envelope: &Envelope,
    ) -> Result<(), TransportError> {
        let queue = self
            .codec
            .validate_reply_queue(request_meta)
            .map_err(|_| TransportError::Rejected)?;
        let reply_meta = WolverineMetadata::for_response(
            request_meta,
            request_id,
            reply_envelope.id(),
            reply_envelope.created_at(),
        );
        let frame = self
            .codec
            .encode(reply_envelope, &reply_meta, Utc::now())
            .map_err(|_| TransportError::Rejected)?;
        publisher
            .publish_wolverine_reply_queue(&queue, &frame.body, &frame.properties)
            .await
    }

    /// Emits an `InteropFriendly` confirmed DLQ copy with flat Wolverine
    /// diagnostic headers before individually acknowledging `original`.
    pub async fn dead_letter_interop(
        &self,
        publisher: &Publisher,
        destination: &str,
        original: &mut HeldMessage,
        failure: DeadLetterFailure<'_>,
    ) -> Result<DeadLetterReport, TransportError> {
        let (body, props) = original
            .native_interop()
            .map_err(|_| TransportError::Rejected)?;
        let frame = self
            .codec
            .encode_dead_letter(body, props, original.source_queue(), failure)
            .map_err(|_| TransportError::Rejected)?;
        publisher
            .dead_letter_wolverine(destination, original, &frame.body, &frame.properties)
            .await
    }
}

/// Normalizes a `.NET RabbitMQ.Client`-style AMQP URI whose trailing `"/"`
/// path represents the default `"/"` vhost so `lapin` / `amq-protocol-uri`
/// selects `"/"` rather than an empty vhost name (`""`).
///
/// Explicit vhost paths (such as `"/%2f"` or `"/tenant-a"`) and URIs without a
/// path segment are returned unchanged.
pub fn normalize_wolverine_amqp_uri(uri: &str) -> String {
    let Ok(mut parsed) = url::Url::parse(uri) else {
        return uri.to_owned();
    };
    if matches!(parsed.scheme(), "amqp" | "amqps") && parsed.path() == "/" {
        parsed.set_path("/%2f");
        return parsed.into();
    }
    uri.to_owned()
}

fn decode_amqp_header_value(value: &AMQPValue) -> Result<Option<String>, WolverineError> {
    match value {
        AMQPValue::Void => Ok(None),
        AMQPValue::ShortString(s) => Ok(Some(s.as_str().to_owned())),
        AMQPValue::LongString(s) => {
            let text = std::str::from_utf8(s.as_bytes()).map_err(|_| WolverineError::Malformed)?;
            Ok(Some(text.to_owned()))
        }
        AMQPValue::ByteArray(b) => {
            let text = std::str::from_utf8(b.as_slice()).map_err(|_| WolverineError::Malformed)?;
            Ok(Some(text.to_owned()))
        }
        AMQPValue::Boolean(b) => Ok(Some(if *b { "true" } else { "false" }.to_owned())),
        AMQPValue::ShortShortInt(n) => Ok(Some(n.to_string())),
        AMQPValue::ShortShortUInt(n) => Ok(Some(n.to_string())),
        AMQPValue::ShortInt(n) => Ok(Some(n.to_string())),
        AMQPValue::ShortUInt(n) => Ok(Some(n.to_string())),
        AMQPValue::LongInt(n) => Ok(Some(n.to_string())),
        AMQPValue::LongUInt(n) => Ok(Some(n.to_string())),
        AMQPValue::LongLongInt(n) => Ok(Some(n.to_string())),
        AMQPValue::Timestamp(n) => Ok(Some(n.to_string())),
        AMQPValue::FieldTable(_) | AMQPValue::FieldArray(_) => Ok(None),
        _ => Err(WolverineError::Malformed),
    }
}
