//! Opt-in Wolverine V6.62.0 Amazon SNS wire interoperability adapter.
//!
//! Matches `DefaultSnsEnvelopeMapper` (Base64-encoded binary `EnvelopeSerializer`
//! body + single `wolverine-protocol-version = "1.0"` String attribute) and
//! `RawJsonSnsEnvelopeMapper` (`RawJson`, zero attributes) while leaving native
//! `raddle-sns` publishing and topology defaults unchanged.
//!
//! SNS has no native per-message delay (`DelaySeconds` is always `0` on SNS
//! routes); FIFO topics support both explicit `MessageDeduplicationId` and
//! `ContentBasedDeduplication` via [`Route::broker_content_deduplication`].

use std::sync::Arc;

use chrono::{DateTime, Utc};
use raddle::wire::{Envelope, WireMessage};
use raddle_serialization::wolverine::metadata::WolverineMetadata;
use raddle_serialization::wolverine::{
    WolverineDecoded, WolverineEndpointBinding, WolverineEndpointUri, WolverineError,
};
use raddle_sqs::wolverine::{
    WolverineSnsNotification, WolverineSqsCodec, WolverineSqsEnvelopeMapper,
    WolverineSqsIdentityScope, unwrap_sns_notification,
};

use crate::{
    DeliveryOptions, EnvelopeMapper, Error, Message, Publication, Publisher, RawJson, Route, Topic,
};

pub use raddle_sqs::wolverine::{
    WolverineSnsNotification as SnsNotification, unwrap_sns_notification as unwrap_notification,
};

/// Returns a raw JSON [`EnvelopeMapper`] wire-compatible with Wolverine's
/// `RawJsonSnsEnvelopeMapper` (raw JSON body, zero attributes).
pub fn raw_json_mapper<M: WireMessage>() -> Result<RawJson, Error> {
    RawJson::for_type::<M>()
}

/// Stateless Amazon SNS codec matching Wolverine V6.62.0's
/// `DefaultSnsEnvelopeMapper` (Base64 binary `EnvelopeSerializer` + single
/// `wolverine-protocol-version = "1.0"` attribute).
#[derive(Clone)]
pub struct WolverineSnsCodec {
    inner: WolverineSqsCodec,
}

impl WolverineSnsCodec {
    /// Creates a new SNS Wolverine codec backed by an explicit endpoint binding.
    pub fn new(binding: Arc<WolverineEndpointBinding>) -> Self {
        Self {
            inner: WolverineSqsCodec::new(binding),
        }
    }

    /// Borrows the underlying [`WolverineEndpointBinding`].
    pub fn binding(&self) -> &WolverineEndpointBinding {
        self.inner.binding()
    }

    /// Encodes a canonical [`Envelope`] and [`WolverineMetadata`] sidecar into
    /// a Base64 binary SNS [`Message`] carrying only
    /// `wolverine-protocol-version = "1.0"`.
    pub fn encode_envelope(
        &self,
        envelope: &Envelope,
        meta: &WolverineMetadata,
        media_override: Option<&str>,
    ) -> Result<Message, WolverineError> {
        self.inner.encode_envelope(envelope, meta, media_override)
    }

    /// Decodes a raw or SNS-JSON-wrapped SQS delivery produced by
    /// `DefaultSnsEnvelopeMapper` (matching `SnsTopicEnvelopeMapper.cs`).
    pub fn decode_delivery(
        &self,
        outer: &Message,
        expected_topic_arn: Option<&str>,
        identity_scope: Option<&WolverineSqsIdentityScope>,
        sqs_message_id: Option<&str>,
        fallback_sent_at: Option<DateTime<Utc>>,
    ) -> Result<(Option<WolverineSnsNotification>, WolverineDecoded), WolverineError> {
        self.inner.decode_sns_delivery(
            outer,
            expected_topic_arn,
            identity_scope,
            sqs_message_id,
            fallback_sent_at,
        )
    }

    /// Validates a canonical `sns://{topic}` URI string (preserving `.fifo`).
    pub fn parse_topic_uri(raw: &str) -> Result<String, WolverineError> {
        match WolverineEndpointUri::parse(raw)? {
            WolverineEndpointUri::SnsTopic { topic } => Ok(topic),
            _ => Err(WolverineError::Unsupported),
        }
    }

    /// Unwraps an SNS JSON notification wrapper from an SQS message body
    /// without parsing inner SNS JSON `MessageAttributes`.
    pub fn unwrap_notification(
        outer: &Message,
        expected_topic_arn: Option<&str>,
    ) -> Result<(Option<WolverineSnsNotification>, String), WolverineError> {
        unwrap_sns_notification(outer, expected_topic_arn)
    }
}

/// [`EnvelopeMapper`] adapter plugging [`WolverineSnsCodec`] directly into
/// [`Route::mapper`].
#[derive(Clone)]
pub struct WolverineSnsEnvelopeMapper {
    inner: WolverineSqsEnvelopeMapper,
}

impl WolverineSnsEnvelopeMapper {
    /// Creates an [`EnvelopeMapper`] matching `DefaultSnsEnvelopeMapper`.
    pub fn new(codec: WolverineSnsCodec) -> Self {
        Self {
            inner: WolverineSqsEnvelopeMapper::new(codec.inner),
        }
    }

    /// Attaches default outgoing [`WolverineMetadata`] applied on encode.
    pub fn with_default_metadata(mut self, meta: WolverineMetadata) -> Self {
        self.inner = self.inner.with_default_metadata(meta);
        self
    }
}

impl EnvelopeMapper for WolverineSnsEnvelopeMapper {
    fn encode(&self, envelope: &Envelope) -> Result<Message, Error> {
        self.inner.encode(envelope)
    }

    fn decode(
        &self,
        message: &Message,
        inbound: raddle_sqs::Inbound<'_>,
        limits: raddle::wire::EnvelopeLimits,
    ) -> Result<Envelope, Error> {
        self.inner.decode(message, inbound, limits)
    }
}

/// Bidirectional Amazon SNS peer helper matching `Phase2.Brokers.Core --profile aws-sns`.
#[derive(Clone)]
pub struct WolverineSnsPeer {
    codec: WolverineSnsCodec,
}

impl WolverineSnsPeer {
    /// Creates an SNS peer wrapper around a [`WolverineSnsCodec`].
    pub fn new(codec: WolverineSnsCodec) -> Self {
        Self { codec }
    }

    /// Borrows the underlying [`WolverineSnsCodec`].
    pub fn codec(&self) -> &WolverineSnsCodec {
        &self.codec
    }

    /// Constructs an SNS [`Route`] bound to [`WolverineSnsEnvelopeMapper`] for
    /// a Standard topic.
    pub fn standard_route(
        &self,
        topic: Topic,
        default_meta: WolverineMetadata,
    ) -> Result<Route, Error> {
        if topic.is_fifo() {
            return Err(Error::Configuration);
        }
        let mapper: Arc<dyn EnvelopeMapper> = Arc::new(
            WolverineSnsEnvelopeMapper::new(self.codec.clone()).with_default_metadata(default_meta),
        );
        Ok(Route::new(topic).mapper(mapper))
    }

    /// Constructs an SNS [`Route`] bound to [`WolverineSnsEnvelopeMapper`] for
    /// a FIFO topic, optionally enabling broker `ContentBasedDeduplication`.
    pub fn fifo_route(
        &self,
        topic: Topic,
        default_meta: WolverineMetadata,
        content_based_deduplication: bool,
    ) -> Result<Route, Error> {
        if !topic.is_fifo() {
            return Err(Error::Configuration);
        }
        let mapper: Arc<dyn EnvelopeMapper> = Arc::new(
            WolverineSnsEnvelopeMapper::new(self.codec.clone()).with_default_metadata(default_meta),
        );
        let route = Route::new(topic).mapper(mapper);
        Ok(if content_based_deduplication {
            route.broker_content_deduplication()
        } else {
            route
        })
    }

    /// Publishes one Wolverine message to a Standard SNS topic alias.
    ///
    /// Optional `group` is forwarded as SNS `MessageGroupId`; `deduplication`
    /// and `delay_seconds` are always omitted on Standard SNS topics.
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

    /// Publishes one Wolverine message to a FIFO SNS topic alias with an
    /// explicit `group` and optional `deduplication` key.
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
}
