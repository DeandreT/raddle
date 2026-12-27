//! Opt-in Wolverine V6.62.0 MQTT 5 wire interoperability adapter.
//!
//! Works identically against both `WolverineFx.MQTT` (`MQTTnet` 4.3.7.1207) and
//! `WolverineFx.Mqtt5` (`MQTTnet` 5.2.0.1603). Ordinary Raddle `Session`
//! methods remain untouched and retain native `application/json` wrapped
//! envelope semantics.
//!
//! Incoming `reply-uri`, `tenant-id`, `source`, and native `ResponseTopic`
//! metadata are untrusted wire claims. Reply routing follows strictly
//! `UserProperties["reply-uri"]` (`mqtt://topic/{topic}`) matched against the
//! endpoint's deny-by-default `ReplyUriAllowlist`, ignoring native MQTT 5
//! `ResponseTopic` and `CorrelationData`.

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use raddle::wire::Envelope;
use raddle_serialization::wolverine::metadata::{
    DuplicateHeaderPolicy, WireTimestampMode, WolverineMetadata, is_reserved_binary_header,
};
use raddle_serialization::wolverine::timestamp::{
    BooleanWireStyle, TimestampWireFormat, format_bool, format_timestamp,
};
use raddle_serialization::wolverine::{
    WolverineControlKind, WolverineDecoded, WolverineEndpointBinding, WolverineEndpointUri,
    WolverineError,
};
use uuid::Uuid;

use crate::{Acceptance, Error, HeldMessage, QoS, Session, config, validate_topic};

/// Media type emitted by Wolverine `AckMqttTopic` / `ClearMqttTopic` for
/// zero-byte retained clears (`IntrinsicSerializer.MimeType`).
pub const MQTT_INTRINSIC_MEDIA: &str = "binary/intrinsic";

/// Raddle native wrapped envelope content type rejected on Wolverine interop routes.
const RADDLE_ENVELOPE_MEDIA: &str = "application/vnd.raddle.envelope+json";

/// Encoded MQTT 5 wire frame ready for publication via [`Session::publish_wolverine`]
/// or [`Session::publish_wolverine_topic`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WolverineMqttFrame {
    /// MQTT 5 native `ContentType` property (for example `"application/json"` or `"binary/intrinsic"`).
    pub content_type: String,
    /// MQTT 5 `UserProperties` list matching `WolverineFx.MQTT` / `WolverineFx.Mqtt5`.
    pub user_properties: Vec<(String, String)>,
    /// Raw serialized payload bytes (UTF-8 JSON or 0-byte intrinsic clear).
    pub payload: Vec<u8>,
    /// Whether the MQTT 5 `RETAIN` flag should be set on publication.
    pub retain: bool,
}

/// Parses an optional MQTT 5 shared subscription filter (`$share/{group}/{filter}`).
///
/// Returns `Ok(Some((group, topic_filter)))` for valid shared filters,
/// `Ok(None)` for ordinary topic filters, and `Err(Error::Invalid(_))` for
/// malformed `$share/...` prefixes or invalid topic filters.
pub fn strip_shared_subscription_prefix(filter: &str) -> Result<Option<(&str, &str)>, Error> {
    if let Some(rest) = filter.strip_prefix("$share/") {
        let Some((group, topic_filter)) = rest.split_once('/') else {
            return Err(Error::Invalid("shared subscription syntax"));
        };
        if group.is_empty()
            || group.len() > 128
            || group.contains(['+', '#', '/'])
            || group.chars().any(char::is_control)
        {
            return Err(Error::Invalid("shared subscription group"));
        }
        validate_topic(topic_filter, true)?;
        if filter.len() > 1024 {
            return Err(Error::Invalid("shared subscription length"));
        }
        Ok(Some((group, topic_filter)))
    } else {
        validate_topic(filter, true)?;
        Ok(None)
    }
}

/// Stateless MQTT 5 codec matching Wolverine V6.62.0's `MqttEnvelopeMapper`
/// across both `WolverineFx.MQTT` (MQTTnet 4) and `WolverineFx.Mqtt5` (MQTTnet 5).
#[derive(Clone)]
pub struct WolverineMqttCodec {
    binding: Arc<WolverineEndpointBinding>,
}

impl WolverineMqttCodec {
    /// Creates a new MQTT 5 Wolverine codec backed by an endpoint binding.
    pub fn new(binding: Arc<WolverineEndpointBinding>) -> Self {
        Self { binding }
    }

    /// Borrows the underlying [`WolverineEndpointBinding`].
    pub fn binding(&self) -> &WolverineEndpointBinding {
        &self.binding
    }

    /// Encodes a validated canonical Raddle [`Envelope`] and sidecar
    /// [`WolverineMetadata`] into an MQTT 5 [`WolverineMqttFrame`].
    ///
    /// Mirrors `WolverineFx.MQTT` / `WolverineFx.Mqtt5`:
    /// - Always emits `attempts`, `message-type`, `id`, and `conversation-id` (empty if unset).
    /// - Emits `sent-at` and `deliver-by` in RFC 3339 round-trip UTC format (`"O"`).
    /// - Emits `"True"` (capitalized `.NET bool.ToString()`) for `ack-requested` and `is-response`.
    /// - Omits `wolverine-protocol-version`, `group-id`, `partition-key`, `time-to-send`,
    ///   `user-name`, and `causation-id`.
    pub fn encode(
        &self,
        envelope: &Envelope,
        meta: &WolverineMetadata,
        media_override: Option<&str>,
        retain: bool,
    ) -> Result<WolverineMqttFrame, WolverineError> {
        let (wire_type, content_type, payload) =
            self.binding
                .encode_wire_parts(envelope, meta, media_override)?;
        let user_properties = build_mqtt_user_properties(envelope, &wire_type, meta)?;
        config::interop_properties(&user_properties).map_err(|_| WolverineError::Limits)?;
        Ok(WolverineMqttFrame {
            content_type,
            user_properties,
            payload,
            retain,
        })
    }

    /// Encodes a zero-byte retained MQTT 5 clear frame matching Wolverine's
    /// `AckMqttTopic` / `ClearMqttTopic` (`ContentType = "binary/intrinsic"`).
    pub fn encode_intrinsic_clear(
        &self,
        id: Uuid,
        sent_at: DateTime<Utc>,
        meta: &WolverineMetadata,
    ) -> Result<WolverineMqttFrame, WolverineError> {
        if id.is_nil() {
            return Err(WolverineError::Malformed);
        }
        let mut user_properties = vec![
            ("attempts".to_owned(), meta.attempts.to_string()),
            ("id".to_owned(), id.to_string()),
            (
                "conversation-id".to_owned(),
                meta.conversation_id
                    .map_or_else(String::new, |u| u.to_string()),
            ),
            (
                "sent-at".to_owned(),
                format_timestamp(sent_at, TimestampWireFormat::Rfc3339RoundTrip),
            ),
        ];
        if let Some(message_type) = meta.message_type.as_deref() {
            user_properties.push(("message-type".to_owned(), message_type.to_owned()));
        }
        if let Some(source) = meta.source.as_deref() {
            user_properties.push(("source".to_owned(), source.to_owned()));
        }
        config::interop_properties(&user_properties).map_err(|_| WolverineError::Limits)?;
        Ok(WolverineMqttFrame {
            content_type: MQTT_INTRINSIC_MEDIA.to_owned(),
            user_properties,
            payload: Vec::new(),
            retain: true,
        })
    }

    /// Decodes raw MQTT 5 delivery components into a [`WolverineDecoded`] disposition.
    ///
    /// Accepts duplicate `UserProperties` with last-wins semantics, parses
    /// timestamps across RFC 3339, broker legacy, and invariant
    /// `DateTimeOffset.ToString()` formats, and recognizes `wolverine-ping` as
    /// well as zero-byte `binary/intrinsic` or empty retained clears. Native
    /// `ResponseTopic` and `CorrelationData` are intentionally ignored.
    pub fn decode(
        &self,
        content_type: Option<&str>,
        user_properties: &[(String, String)],
        payload: &[u8],
        retained: bool,
        fallback_sent_at: Option<DateTime<Utc>>,
    ) -> Result<WolverineDecoded, WolverineError> {
        if content_type.is_some_and(|m| m.eq_ignore_ascii_case(RADDLE_ENVELOPE_MEDIA)) {
            return Err(WolverineError::Unsupported);
        }
        config::interop_properties(user_properties).map_err(|_| WolverineError::Limits)?;
        let meta = WolverineMetadata::from_wire_headers(
            user_properties
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str())),
            WireTimestampMode::Mqtt,
            DuplicateHeaderPolicy::LastWins,
            self.binding.limits(),
        )?;
        if retained && payload.is_empty() {
            return Ok(WolverineDecoded::Control {
                kind: WolverineControlKind::MqttIntrinsicClear,
                metadata: meta,
            });
        }
        self.binding
            .decode_wire_parts(meta, content_type, payload, None, fallback_sent_at)
    }

    /// Decodes a [`HeldMessage`] received from [`Session::receive`] without
    /// consuming or acknowledging its native broker receipt.
    pub fn decode_held(
        &self,
        message: &HeldMessage,
        fallback_sent_at: Option<DateTime<Utc>>,
    ) -> Result<WolverineDecoded, WolverineError> {
        message
            .validate_interop_native()
            .map_err(|_| WolverineError::Limits)?;
        self.decode(
            message.content_type(),
            message.user_properties(),
            message.raw(),
            message.retained(),
            fallback_sent_at,
        )
    }

    /// Validates an incoming `UserProperties["reply-uri"]` against the endpoint
    /// allowlist and returns the concrete MQTT topic to publish replies to.
    ///
    /// Native MQTT 5 `ResponseTopic` is never consulted.
    pub fn validate_reply_topic(&self, meta: &WolverineMetadata) -> Result<String, WolverineError> {
        let raw = meta
            .reply_uri
            .as_deref()
            .ok_or(WolverineError::UnallowlistedReplyUri)?;
        match self.binding.validate_reply_uri(raw)? {
            WolverineEndpointUri::MqttTopic { topic, .. } => {
                validate_topic(&topic, false).map_err(|_| WolverineError::UnallowlistedReplyUri)?;
                Ok(topic)
            }
            _ => Err(WolverineError::UnallowlistedReplyUri),
        }
    }
}

/// Bidirectional MQTT 5 peer helper matching `Phase2.Brokers.Mqtt4` and
/// `Phase2.Brokers.Mqtt5`.
///
/// Enforces confirmed QoS 1/2 delivery by default (`require_confirmed = true`),
/// refusing unconfirmed `QoS::AtMostOnce` sends on the strict interop profile.
pub struct WolverineMqttPeer<'a> {
    session: &'a mut Session,
    codec: &'a WolverineMqttCodec,
    require_confirmed: bool,
}

impl<'a> WolverineMqttPeer<'a> {
    /// Creates a strict QoS-confirmed peer wrapper (`QoS::AtMostOnce` refused).
    pub fn new(session: &'a mut Session, codec: &'a WolverineMqttCodec) -> Self {
        Self {
            session,
            codec,
            require_confirmed: true,
        }
    }

    /// Configures whether unconfirmed `QoS::AtMostOnce` sends are rejected
    /// (defaults to `true`).
    pub fn with_require_confirmed(mut self, require_confirmed: bool) -> Self {
        self.require_confirmed = require_confirmed;
        self
    }

    /// Borrows the underlying [`Session`].
    pub fn session(&self) -> &Session {
        self.session
    }

    /// Mutably borrows the underlying [`Session`].
    pub fn session_mut(&mut self) -> &mut Session {
        self.session
    }

    /// Publishes a Wolverine-encoded message to a configured route alias.
    pub async fn publish(
        &mut self,
        alias: &str,
        envelope: &Envelope,
        meta: &WolverineMetadata,
        qos: QoS,
        retain: bool,
    ) -> Result<Acceptance, PeerError> {
        let frame = self.codec.encode(envelope, meta, None, retain)?;
        let acceptance = self
            .session
            .publish_wolverine(
                alias,
                frame.payload,
                &frame.content_type,
                frame.user_properties,
                qos,
                frame.retain,
                self.require_confirmed,
            )
            .await?;
        Ok(acceptance)
    }

    /// Publishes a Wolverine-encoded message to an explicitly allowlisted concrete topic.
    pub async fn publish_topic(
        &mut self,
        topic: &str,
        envelope: &Envelope,
        meta: &WolverineMetadata,
        qos: QoS,
        retain: bool,
    ) -> Result<Acceptance, PeerError> {
        let frame = self.codec.encode(envelope, meta, None, retain)?;
        let acceptance = self
            .session
            .publish_wolverine_topic(
                topic,
                frame.payload,
                &frame.content_type,
                frame.user_properties,
                qos,
                frame.retain,
                self.require_confirmed,
            )
            .await?;
        Ok(acceptance)
    }

    /// Publishes a zero-byte retained `binary/intrinsic` clear frame to a configured alias.
    pub async fn publish_intrinsic_clear(
        &mut self,
        alias: &str,
        id: Uuid,
        sent_at: DateTime<Utc>,
        meta: &WolverineMetadata,
        qos: QoS,
    ) -> Result<Acceptance, PeerError> {
        let frame = self.codec.encode_intrinsic_clear(id, sent_at, meta)?;
        let acceptance = self
            .session
            .publish_wolverine(
                alias,
                frame.payload,
                &frame.content_type,
                frame.user_properties,
                qos,
                true,
                true,
            )
            .await?;
        Ok(acceptance)
    }

    /// Subscribes to an MQTT 5 shared subscription (`$share/{group}/{filter}`).
    pub async fn subscribe_shared(
        &mut self,
        group: &str,
        filter: &str,
        qos: QoS,
    ) -> Result<(), Error> {
        self.session.subscribe_shared(group, filter, qos).await
    }

    /// Polls a bounded batch of held deliveries from the MQTT 5 session.
    pub async fn receive_batch(
        &mut self,
        limit: usize,
        wait: Duration,
    ) -> Result<Vec<HeldMessage>, Error> {
        self.session.receive(limit, wait).await
    }

    /// Decodes a held delivery without settling its broker receipt.
    pub fn decode_held(
        &self,
        message: &HeldMessage,
        fallback_sent_at: Option<DateTime<Utc>>,
    ) -> Result<WolverineDecoded, WolverineError> {
        self.codec.decode_held(message, fallback_sent_at)
    }

    /// Manually sends MQTT 5 `PUBACK` / `PUBCOMP` for a processed delivery.
    pub async fn complete(&mut self, message: &mut HeldMessage) -> Result<(), Error> {
        self.session.complete(message).await
    }

    /// Sends a Wolverine reply to the request's allowlisted `UserProperties["reply-uri"]`.
    ///
    /// Constructs response metadata with `is-response = "True"`, preserving
    /// free-form `correlation-id` and binding `conversation-id = request_id`.
    pub async fn send_allowlisted_reply(
        &mut self,
        request_meta: &WolverineMetadata,
        request_id: Uuid,
        response: &Envelope,
        qos: QoS,
    ) -> Result<Acceptance, PeerError> {
        let topic = self.codec.validate_reply_topic(request_meta)?;
        let response_meta = WolverineMetadata::for_response(
            request_meta,
            request_id,
            response.id(),
            response.created_at(),
        );
        self.publish_topic(&topic, response, &response_meta, qos, false)
            .await
    }
}

/// Combined error returned by [`WolverineMqttPeer`] publish and reply helpers.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PeerError {
    /// Wolverine wire encoding, decoding, or reply-URI allowlist error.
    #[error(transparent)]
    Wire(#[from] WolverineError),
    /// Underlying MQTT 5 session transport error.
    #[error(transparent)]
    Transport(#[from] Error),
}

fn build_mqtt_user_properties(
    envelope: &Envelope,
    wire_type: &str,
    meta: &WolverineMetadata,
) -> Result<Vec<(String, String)>, WolverineError> {
    let mut props = Vec::with_capacity(16 + meta.foreign_headers.len());
    // Wolverine MqttEnvelopeMapper always emits attempts, message-type, id, and conversation-id.
    props.push(("attempts".to_owned(), meta.attempts.to_string()));
    props.push(("message-type".to_owned(), wire_type.to_owned()));
    props.push(("id".to_owned(), envelope.id().to_string()));
    props.push((
        "conversation-id".to_owned(),
        meta.conversation_id
            .map_or_else(String::new, |id| id.to_string()),
    ));
    props.push((
        "sent-at".to_owned(),
        format_timestamp(envelope.created_at(), TimestampWireFormat::Rfc3339RoundTrip),
    ));
    if !meta.accepted_content_types.is_empty() {
        props.push((
            "accepted-content-types".to_owned(),
            meta.accepted_content_types.join(","),
        ));
    }
    if let Some(correlation_id) = meta.correlation_id.as_deref() {
        props.push(("correlation-id".to_owned(), correlation_id.to_owned()));
    }
    if let Some(reply_uri) = meta.reply_uri.as_deref() {
        props.push(("reply-uri".to_owned(), reply_uri.to_owned()));
    }
    if let Some(reply_requested) = meta.reply_requested.as_deref() {
        props.push(("reply-requested".to_owned(), reply_requested.to_owned()));
    }
    if meta.is_response {
        props.push((
            "is-response".to_owned(),
            format_bool(true, BooleanWireStyle::BinaryCapitalized).to_owned(),
        ));
    }
    if meta.ack_requested {
        props.push((
            "ack-requested".to_owned(),
            format_bool(true, BooleanWireStyle::BinaryCapitalized).to_owned(),
        ));
    }
    if let Some(deliver_by) = meta.deliver_by {
        props.push((
            "deliver-by".to_owned(),
            format_timestamp(deliver_by, TimestampWireFormat::Rfc3339RoundTrip),
        ));
    }
    if let Some(deduplication_id) = meta.deduplication_id.as_deref() {
        props.push(("deduplication-id".to_owned(), deduplication_id.to_owned()));
    }
    if let Some(saga_id) = meta.saga_id.as_deref() {
        props.push(("saga-id".to_owned(), saga_id.to_owned()));
    }
    if let Some(source) = meta.source.as_deref() {
        props.push(("source".to_owned(), source.to_owned()));
    }
    if let Some(tenant_id) = meta.tenant_id.as_deref() {
        props.push(("tenant-id".to_owned(), tenant_id.to_owned()));
    }
    if let Some(parent_id) = meta.parent_id.as_deref() {
        props.push(("parent-id".to_owned(), parent_id.to_owned()));
    }
    if let Some(destination) = meta.destination.as_deref() {
        props.push(("destination".to_owned(), destination.to_owned()));
    }
    if let Some(topic_name) = meta.topic_name.as_deref() {
        props.push(("topic-name".to_owned(), topic_name.to_owned()));
    }
    for (key, value) in &meta.foreign_headers {
        if is_reserved_binary_header(key)
            || key == "sent-at"
            || key == "causation-id"
            || key == "wolverine-protocol-version"
            || key == "raddle-id"
        {
            return Err(WolverineError::Reserved);
        }
        props.push((key.clone(), value.clone()));
    }
    Ok(props)
}
