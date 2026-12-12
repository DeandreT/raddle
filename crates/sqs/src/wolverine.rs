//! Opt-in Wolverine V6.62.0 Amazon SQS wire interoperability adapter.
//!
//! Matches `DefaultSqsEnvelopeMapper`, `RawJsonSqsEnvelopeMapper`,
//! `SnsTopicEnvelopeMapper`, and `SqsMessageIdentity` from Wolverine V6.62.0
//! while leaving Raddle's native `Canonical`, `RawJson`, and `CloudEvents`
//! mappers unchanged.
//!
//! **Held boundary:** SQS scheduled handler retry (Wolverine-style `DeferAsync`
//! delete-and-republish) is explicitly excluded. Outbound Standard SQS send
//! delay (`DelaySeconds` `1..=900`) is supported via
//! [`validate_standard_outbound_delay`] and [`DeliveryOptions::delay_seconds`];
//! handler retry remains strictly `ChangeMessageVisibilityBatch` via
//! [`Receiver::retry_after`].

use std::collections::BTreeMap;
use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use chrono::{DateTime, Utc};
use raddle::wire::{Envelope, EnvelopeLimits, WireMessage};
use raddle_serialization::wolverine::binary;
use raddle_serialization::wolverine::identity::{select_sqs_identity_source, sqs_message_identity};
use raddle_serialization::wolverine::metadata::{
    PROTOCOL_VERSION_KEY, PROTOCOL_VERSION_VALUE, WolverineMetadata,
};
use raddle_serialization::wolverine::{
    WolverineDecoded, WolverineEndpointBinding, WolverineEndpointUri, WolverineError,
};
use serde::Deserialize;
use uuid::Uuid;

use crate::{
    Attribute, Delivery, DeliveryOptions, EnvelopeMapper, Error, Inbound, Message, Publication,
    Publisher, Queue, QueueName, RawJson, Receiver, Schedule,
};

/// Maximum Standard SQS outbound per-message `DelaySeconds`.
pub const MAX_STANDARD_DELAY_SECONDS: u16 = 900;

/// Scope inputs for Wolverine's deterministic `SqsMessageIdentity` UUIDv5
/// derivation (`sns` > `fragments` > `sqs` precedence).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WolverineSqsIdentityScope {
    /// Configured broker/endpoint identifier.
    pub broker: String,
    /// Optional configured tenant identifier (never read from untrusted attributes).
    pub tenant_id: Option<String>,
    /// SQS queue name (including `.fifo` suffix when applicable).
    pub queue_name: String,
}

impl WolverineSqsIdentityScope {
    /// Derives Wolverine's deterministic fallback UUID using exact
    /// `SqsMessageIdentity.cs` precedence (`sns` > `fragments` > `sqs`).
    pub fn derive_identity(
        &self,
        sns_message_id: Option<&str>,
        fragments_key: Option<&str>,
        sqs_message_id: Option<&str>,
    ) -> Uuid {
        let (kind, selected) =
            select_sqs_identity_source(sns_message_id, fragments_key, sqs_message_id);
        sqs_message_identity(
            &self.broker,
            self.tenant_id.as_deref(),
            &self.queue_name,
            kind,
            selected,
        )
    }
}

/// Unwrapped Amazon SNS notification metadata extracted from an SQS body
/// matching Wolverine's `SnsTopicEnvelopeMapper.cs`.
///
/// Inner SNS JSON `MessageAttributes` are intentionally not parsed.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WolverineSnsNotification {
    /// SNS notification `MessageId` (highest precedence for `SqsMessageIdentity`).
    pub message_id: String,
    /// SNS `TopicArn` reported in the wrapper (verified when an expected ARN is configured).
    pub topic_arn: String,
    /// Optional UTC notification timestamp from the wrapper.
    pub timestamp: Option<DateTime<Utc>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct RawSnsNotification {
    #[serde(rename = "Type")]
    kind: String,
    message_id: String,
    topic_arn: String,
    timestamp: Option<DateTime<Utc>>,
    message: String,
}

/// Unwraps an Amazon SNS JSON notification wrapper from an SQS message body
/// matching Wolverine's `SnsTopicEnvelopeMapper.cs`.
///
/// - When `expected_topic_arn` is `Some(arn)`, requires a valid `"Notification"`
///   JSON wrapper whose `TopicArn` matches `arn` exactly; raw or mismatched
///   deliveries fail closed.
/// - When `expected_topic_arn` is `None`, unwraps a valid `"Notification"` JSON
///   wrapper if present and otherwise returns `(None, outer.body.clone())` for
///   `RawMessageDelivery = true` deliveries.
pub fn unwrap_sns_notification(
    outer: &Message,
    expected_topic_arn: Option<&str>,
) -> Result<(Option<WolverineSnsNotification>, String), WolverineError> {
    if outer.body.is_empty() {
        return Err(WolverineError::Malformed);
    }
    match serde_json::from_str::<RawSnsNotification>(&outer.body) {
        Ok(wrapper) => {
            if wrapper.kind != "Notification"
                || wrapper.message_id.is_empty()
                || wrapper.topic_arn.is_empty()
                || wrapper.message.is_empty()
            {
                if expected_topic_arn.is_some() {
                    return Err(WolverineError::Malformed);
                }
                return Ok((None, outer.body.clone()));
            }
            if expected_topic_arn.is_some_and(|expected| expected != wrapper.topic_arn) {
                return Err(WolverineError::Unsupported);
            }
            let notification = WolverineSnsNotification {
                message_id: wrapper.message_id,
                topic_arn: wrapper.topic_arn,
                timestamp: wrapper.timestamp,
            };
            Ok((Some(notification), wrapper.message))
        }
        Err(_) => {
            if expected_topic_arn.is_some() {
                return Err(WolverineError::Malformed);
            }
            Ok((None, outer.body.clone()))
        }
    }
}

/// Validates an outbound Standard SQS per-message send delay (`1..=900` seconds).
///
/// Refuses FIFO queues and delays above `900` seconds. This covers outbound
/// Standard SQS send delay only; SQS scheduled handler retry remains excluded.
pub fn validate_standard_outbound_delay(
    queue: &Queue,
    delay_seconds: u16,
) -> Result<Schedule, Error> {
    if delay_seconds == 0 {
        return Ok(Schedule::Immediate);
    }
    if queue.name().is_fifo() || delay_seconds > MAX_STANDARD_DELAY_SECONDS {
        return Err(Error::Rejected);
    }
    Ok(Schedule::Native(delay_seconds))
}

/// Returns a raw JSON [`EnvelopeMapper`] wire-compatible with Wolverine's
/// `RawJsonSqsEnvelopeMapper` (raw JSON body, zero message attributes).
pub fn raw_json_mapper<M: WireMessage>() -> Result<RawJson, Error> {
    RawJson::for_type::<M>()
}

/// Stateless Base64 binary `EnvelopeSerializer` codec matching Wolverine
/// V6.62.0's `DefaultSqsEnvelopeMapper` (and `DefaultSnsEnvelopeMapper`).
#[derive(Clone)]
pub struct WolverineSqsCodec {
    binding: Arc<WolverineEndpointBinding>,
}

impl WolverineSqsCodec {
    /// Creates a new SQS/SNS Base64 binary Wolverine codec backed by an endpoint binding.
    pub fn new(binding: Arc<WolverineEndpointBinding>) -> Self {
        Self { binding }
    }

    /// Borrows the underlying [`WolverineEndpointBinding`].
    pub fn binding(&self) -> &WolverineEndpointBinding {
        &self.binding
    }

    /// Encodes a canonical [`Envelope`] and [`WolverineMetadata`] sidecar into
    /// a Base64-encoded binary `EnvelopeSerializer` [`Message`] carrying only
    /// the single `wolverine-protocol-version = "1.0"` String attribute.
    pub fn encode_envelope(
        &self,
        envelope: &Envelope,
        meta: &WolverineMetadata,
        media_override: Option<&str>,
    ) -> Result<Message, WolverineError> {
        let binary = self
            .binding
            .encode_binary_single(envelope, meta, media_override)?;
        let body = STANDARD.encode(&binary);
        let attributes = BTreeMap::from([(
            PROTOCOL_VERSION_KEY.to_owned(),
            Attribute::string(PROTOCOL_VERSION_VALUE),
        )]);
        Ok(Message { body, attributes })
    }

    /// Decodes a Base64-encoded binary `EnvelopeSerializer` [`Message`] into a
    /// [`WolverineDecoded`] disposition.
    ///
    /// Native SQS message attributes are ignored, matching
    /// `DefaultSqsEnvelopeMapper.cs`. Raddle canonical JSON payloads fail
    /// Base64/binary decoding cleanly with [`WolverineError::Malformed`].
    pub fn decode_message(
        &self,
        message: &Message,
        fallback_id: Option<Uuid>,
        fallback_sent_at: Option<DateTime<Utc>>,
    ) -> Result<WolverineDecoded, WolverineError> {
        self.decode_base64_body(&message.body, fallback_id, fallback_sent_at)
    }

    /// Decodes a raw Base64-encoded binary `EnvelopeSerializer` body string.
    pub fn decode_base64_body(
        &self,
        body: &str,
        fallback_id: Option<Uuid>,
        fallback_sent_at: Option<DateTime<Utc>>,
    ) -> Result<WolverineDecoded, WolverineError> {
        if body.is_empty() {
            return Err(WolverineError::Malformed);
        }
        let bytes = STANDARD
            .decode(body.as_bytes())
            .map_err(|_| WolverineError::Malformed)?;
        let raw = binary::decode_single(&bytes, self.binding.limits().binary)?;
        let meta = WolverineMetadata::from_binary_envelope(&raw, self.binding.limits())?;
        self.binding.decode_wire_parts(
            meta,
            None,
            &raw.body,
            fallback_id,
            Some(raw.sent_at).or(fallback_sent_at),
        )
    }

    /// Unwraps an optional SNS JSON notification envelope and decodes its inner
    /// Base64 binary Wolverine envelope, deriving fallback identity via
    /// [`WolverineSqsIdentityScope`] when supplied.
    pub fn decode_sns_delivery(
        &self,
        outer: &Message,
        expected_topic_arn: Option<&str>,
        identity_scope: Option<&WolverineSqsIdentityScope>,
        sqs_message_id: Option<&str>,
        fallback_sent_at: Option<DateTime<Utc>>,
    ) -> Result<(Option<WolverineSnsNotification>, WolverineDecoded), WolverineError> {
        let (notification, inner_body) = unwrap_sns_notification(outer, expected_topic_arn)?;
        let fallback_id = identity_scope.map(|scope| {
            scope.derive_identity(
                notification.as_ref().map(|n| n.message_id.as_str()),
                None,
                sqs_message_id,
            )
        });
        let sent_at = notification
            .as_ref()
            .and_then(|n| n.timestamp)
            .or(fallback_sent_at);
        let decoded = self.decode_base64_body(&inner_body, fallback_id, sent_at)?;
        Ok((notification, decoded))
    }

    /// Validates an incoming `reply-uri` (`sqs://{queue}`) against the endpoint
    /// allowlist and returns the validated [`QueueName`] (preserving `.fifo`).
    pub fn validate_reply_queue(
        &self,
        meta: &WolverineMetadata,
    ) -> Result<QueueName, WolverineError> {
        let raw = meta
            .reply_uri
            .as_deref()
            .ok_or(WolverineError::UnallowlistedReplyUri)?;
        match self.binding.validate_reply_uri(raw)? {
            WolverineEndpointUri::SqsQueue { queue } => {
                QueueName::new(queue).map_err(|_| WolverineError::UnallowlistedReplyUri)
            }
            _ => Err(WolverineError::UnallowlistedReplyUri),
        }
    }
}

/// [`EnvelopeMapper`] adapter plugging [`WolverineSqsCodec`] directly into
/// [`crate::Route::mapper`] and [`crate::Receiver::mapper`].
#[derive(Clone)]
pub struct WolverineSqsEnvelopeMapper {
    codec: WolverineSqsCodec,
    default_meta: WolverineMetadata,
}

impl WolverineSqsEnvelopeMapper {
    /// Creates an [`EnvelopeMapper`] using Base64 binary `EnvelopeSerializer` framing.
    pub fn new(codec: WolverineSqsCodec) -> Self {
        Self {
            codec,
            default_meta: WolverineMetadata::default(),
        }
    }

    /// Attaches default outgoing [`WolverineMetadata`] (for example `source` or
    /// `reply_uri`) applied on [`EnvelopeMapper::encode`]. Explicit correlation
    /// and parent IDs take precedence over native correlation and causation respectively.
    pub fn with_default_metadata(mut self, meta: WolverineMetadata) -> Self {
        self.default_meta = meta;
        self
    }

    /// Borrows the underlying [`WolverineSqsCodec`].
    pub fn codec(&self) -> &WolverineSqsCodec {
        &self.codec
    }
}

impl EnvelopeMapper for WolverineSqsEnvelopeMapper {
    fn encode(&self, envelope: &Envelope) -> Result<Message, Error> {
        // Neither one-way publisher can fulfill native RPC. Check before header filtering.
        if [
            "raddle-reply-to",
            "raddle-request-token",
            "raddle-reply-mode",
        ]
        .iter()
        .any(|key| envelope.headers().contains_key(*key))
        {
            return Err(Error::Rejected);
        }
        let mut metadata = self.default_meta.clone();
        if metadata.correlation_id.is_none() {
            metadata.correlation_id = envelope.correlation_id().map(|id| id.to_string());
        }
        if metadata.parent_id.is_none() {
            metadata.parent_id = envelope.causation_id().map(|id| id.to_string());
        }
        self.codec
            .encode_envelope(envelope, &metadata, None)
            .map_err(|_| Error::Mapping)
    }

    fn decode(
        &self,
        message: &Message,
        inbound: Inbound<'_>,
        limits: EnvelopeLimits,
    ) -> Result<Envelope, Error> {
        let decoded = self
            .codec
            .decode_message(message, Some(inbound.id), Some(inbound.created_at))
            .map_err(|_| Error::Mapping)?;
        match decoded {
            WolverineDecoded::Message(wolverine) => {
                wolverine
                    .envelope
                    .validate(limits)
                    .map_err(|_| Error::Mapping)?;
                Ok(wolverine.envelope)
            }
            _ => Err(Error::Mapping),
        }
    }
}

/// Combined error returned by [`WolverineSqsPeer`] publish and receive helpers.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PeerError {
    /// Wolverine wire encoding, decoding, or reply-URI allowlist error.
    #[error(transparent)]
    Wire(#[from] WolverineError),
    /// Underlying SQS transport error.
    #[error(transparent)]
    Transport(#[from] Error),
}

/// Bidirectional Amazon SQS peer helper matching `Phase2.Brokers.Core --profile aws-sqs`.
///
/// Supports Standard sends, Standard outbound `DelaySeconds` (`1..=900` only),
/// FIFO sends, raw and wrapped SNS-to-SQS receives, manual `DeleteMessage`
/// completion, and visibility-timeout retry (`ChangeMessageVisibilityBatch`).
/// Scheduled handler retry (delete + delayed republish) is not implemented.
#[derive(Clone)]
pub struct WolverineSqsPeer {
    codec: WolverineSqsCodec,
}

impl WolverineSqsPeer {
    /// Creates a bidirectional SQS peer wrapper around a [`WolverineSqsCodec`].
    pub fn new(codec: WolverineSqsCodec) -> Self {
        Self { codec }
    }

    /// Borrows the underlying [`WolverineSqsCodec`].
    pub fn codec(&self) -> &WolverineSqsCodec {
        &self.codec
    }

    /// Publishes one message to a Standard SQS route alias configured with
    /// [`WolverineSqsEnvelopeMapper`].
    pub async fn publish_standard(
        &self,
        publisher: &Publisher,
        alias: &str,
        envelope: &Envelope,
        group: Option<&str>,
    ) -> Result<Publication, Error> {
        publisher
            .publish_with(
                alias,
                envelope,
                DeliveryOptions {
                    group,
                    deduplication: None,
                    delay_seconds: 0,
                },
            )
            .await
    }

    /// Publishes one message to a Standard SQS route alias with native outbound
    /// `DelaySeconds` (`1..=900`). Refuses FIFO queues and out-of-range delays.
    pub async fn publish_standard_delayed(
        &self,
        publisher: &Publisher,
        alias: &str,
        queue: &Queue,
        envelope: &Envelope,
        delay_seconds: u16,
    ) -> Result<Publication, Error> {
        let delay = match validate_standard_outbound_delay(queue, delay_seconds)? {
            Schedule::Immediate => 0,
            Schedule::Native(secs) => secs,
            Schedule::Durable => return Err(Error::Rejected),
        };
        publisher
            .publish_with(
                alias,
                envelope,
                DeliveryOptions {
                    group: None,
                    deduplication: None,
                    delay_seconds: delay,
                },
            )
            .await
    }

    /// Publishes one message to a FIFO SQS route alias configured with
    /// [`WolverineSqsEnvelopeMapper`] (passing `None` for `deduplication` relies
    /// on queue `ContentBasedDeduplication` when `Route::broker_content_deduplication`
    /// is configured, or falls back to the envelope ID otherwise).
    pub async fn publish_fifo(
        &self,
        publisher: &Publisher,
        alias: &str,
        envelope: &Envelope,
        group: &str,
        deduplication: Option<&str>,
    ) -> Result<Publication, Error> {
        publisher
            .publish_with(
                alias,
                envelope,
                DeliveryOptions {
                    group: Some(group),
                    deduplication,
                    delay_seconds: 0,
                },
            )
            .await
    }

    /// Receives one bounded batch from `receiver` and decodes each held delivery
    /// with full [`WolverineDecoded`] and optional [`WolverineSnsNotification`]
    /// metadata without deleting its receipt.
    pub async fn receive_decoded(
        &self,
        receiver: &mut Receiver,
        expected_sns_topic_arn: Option<&str>,
        identity_scope: Option<&WolverineSqsIdentityScope>,
    ) -> Result<Vec<(Delivery, Option<WolverineSnsNotification>, WolverineDecoded)>, PeerError>
    {
        let deliveries = receiver.receive().await?;
        let mut results = Vec::with_capacity(deliveries.len());
        for delivery in deliveries {
            let raw = delivery.message()?;
            let (notif, decoded) = self.codec.decode_sns_delivery(
                raw,
                expected_sns_topic_arn,
                identity_scope,
                delivery.message_id(),
                None,
            )?;
            results.push((delivery, notif, decoded));
        }
        Ok(results)
    }

    /// Deletes a held delivery's SQS receipt after handling or durable custody.
    pub async fn complete(
        &self,
        receiver: &Receiver,
        delivery: &mut Delivery,
    ) -> Result<(), Error> {
        receiver.complete(delivery).await
    }

    /// Adjusts visibility timeout via `ChangeMessageVisibilityBatch` without
    /// deleting or republishing the original message.
    pub async fn retry_after(
        &self,
        receiver: &Receiver,
        delivery: &mut Delivery,
        seconds: u32,
    ) -> Result<(), Error> {
        receiver.retry_after(delivery, seconds).await
    }
}
