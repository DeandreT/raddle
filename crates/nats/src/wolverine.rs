//! Opt-in Wolverine V6.62.0 Core NATS & JetStream wire adapter and
//! bidirectional peer harness entrypoint (`feature = "wolverine-interop"`).
//!
//! Native Raddle NATS framing, `_INBOX.` Core reply restrictions, and hashed
//! JetStream deduplication remain unchanged for default callers. Foreign wire
//! headers (`tenant-id`, `source`, `reply-uri`, `nats-*`) never grant origin
//! or tenant authority.

use std::sync::Arc;
use std::time::Duration;

use async_nats::HeaderMap;
use chrono::{DateTime, Utc};
use raddle::transport::{Transport, TransportError};
use raddle::wire::Envelope;
use raddle_serialization::wolverine::identity::jetstream_message_identity;
use raddle_serialization::wolverine::metadata::{
    DuplicateHeaderPolicy, PROTOCOL_VERSION_KEY, PROTOCOL_VERSION_VALUE, WireTimestampMode,
    WolverineMetadata, truncate_exception_stack,
};
use raddle_serialization::wolverine::uri::WolverineEndpointUri;
use raddle_serialization::wolverine::{WolverineDecoded, WolverineEndpointBinding, WolverineError};
use uuid::Uuid;

use crate::{
    Core, CoreMessage, CoreReceiver, Error, HeldMessage, JetStream, Receipt, Receiver,
    ScheduleResult,
};

/// Case-sensitive prefix stripped when forwarding a failed JetStream message
/// to a Wolverine dead-letter subject (lowercase `nats-*` diagnostics remain).
pub const CONTROL_HEADER_PREFIX: &str = "Nats-";

/// Diagnostic header stamped by Wolverine JetStream DLQ forwarding.
pub const DLQ_ORIGINAL_SUBJECT_HEADER: &str = "x-dlq-original-subject";

/// Default Wolverine JetStream schedule subject suffix (`{subject}.scheduled.{id:N}`).
pub const DEFAULT_SCHEDULE_SUFFIX: &str = ".scheduled";

/// Encoded Wolverine NATS/JetStream message ready for Core or JetStream send.
#[derive(Clone, Debug)]
pub struct WolverineNatsMessage {
    /// Unprefixed Wolverine headers (zero `Nats-*` control headers).
    pub headers: HeaderMap,
    /// Raw serialized payload bytes (non-empty for ordinary messages).
    pub body: Vec<u8>,
    /// Raw `Nats-Msg-Id` deduplication identifier (default `envelope.id()`).
    pub msg_id: String,
    /// Optional wire `ReplyTo` subject (also duplicated in `reply-uri` header
    /// to prevent `NatsEnvelopeMapper`'s `ReplyTo` clobber).
    pub reply_to: Option<String>,
}

/// Deterministic `JetStreamMessageIdentity` UUIDv5 scope
/// (`8f8b9c32-95aa-4f27-b44f-b5087c0b2830`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WolverineJetStreamIdentityScope {
    /// Transport protocol/name (default `"nats"`).
    pub transport: String,
    /// Optional configured tenant identifier (never read from wire headers).
    pub tenant_id: Option<String>,
    /// JetStream stream name.
    pub stream: String,
    /// Stream creation timestamp in `.NET` UTC ticks (`0` if unknown).
    pub stream_created_utc_ticks: i64,
    /// JetStream consumer name.
    pub consumer: String,
}

impl WolverineJetStreamIdentityScope {
    /// Derives the exact Wolverine V6.62.0 `JetStreamMessageIdentity` UUIDv5
    /// for `stream_seq`.
    pub fn derive(&self, stream_seq: u64) -> Uuid {
        jetstream_message_identity(
            &self.transport,
            self.tenant_id.as_deref(),
            &self.stream,
            self.stream_created_utc_ticks,
            &self.consumer,
            stream_seq,
        )
    }
}

/// Locally observed failure details for Wolverine JetStream DLQ forwarding.
#[derive(Clone, Copy, Debug)]
pub struct WolverineNatsFailure<'a> {
    /// Exception or error type name.
    pub exception_type: &'a str,
    /// Diagnostic failure message.
    pub message: &'a str,
    /// Stack trace text (`\r\n` and `\r` folded to bare `\n`, truncated to 8,192 chars).
    pub stack: &'a str,
    /// Failure timestamp in Unix milliseconds.
    pub failed_at_ms: i64,
    /// Total processing attempts, including this failure.
    pub attempts: u32,
}

/// Confirmed one-way JetStream MessageBus publisher using Wolverine wire framing.
pub struct WolverinePublisher {
    stream: JetStream,
    codec: WolverineNatsCodec,
}

impl WolverinePublisher {
    /// Binds ordinary sends to the configured JetStream route aliases.
    pub fn new(stream: JetStream, codec: WolverineNatsCodec) -> Self {
        Self { stream, codec }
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
            .encode(envelope, &metadata, None)
            .map_err(|_| TransportError::Rejected)?;
        self.stream
            .send_wolverine(destination, frame.headers, Some(frame.msg_id), frame.body)
            .await
            .map(|_| ())
            .map_err(crate::jetstream::publication_error)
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

/// Bidirectional Wolverine V6.62.0 Core NATS and JetStream wire codec matching
/// `NatsEnvelopeMapper.cs` (`22b06b26`).
#[derive(Clone)]
pub struct WolverineNatsCodec {
    binding: Arc<WolverineEndpointBinding>,
    protocol: String,
    v7_timestamps: bool,
}

impl WolverineNatsCodec {
    /// Constructs a codec using the canonical `"nats"` URI scheme.
    pub fn new(binding: Arc<WolverineEndpointBinding>) -> Self {
        Self {
            binding,
            protocol: "nats".to_owned(),
            v7_timestamps: false,
        }
    }

    /// Write Wolverine V7 UTC round-trip timestamps for `sent-at`,
    /// `time-to-send` and `deliver-by`. Both codecs read either wire format.
    #[must_use]
    pub fn with_v7_timestamps(mut self) -> Self {
        self.v7_timestamps = true;
        self
    }

    /// Overrides the scheme used for named NATS brokers (`{protocol}://subject/{s}`).
    pub fn with_protocol(mut self, protocol: impl Into<String>) -> Self {
        self.protocol = protocol.into();
        self
    }

    /// Borrows the underlying endpoint binding.
    pub fn binding(&self) -> &WolverineEndpointBinding {
        &self.binding
    }

    /// Encodes a validated canonical envelope and Wolverine metadata sidecar
    /// into unprefixed NATS headers + raw JSON body.
    ///
    /// When `reply_subject` is provided (for `R→W` requests), emits **both**
    /// `reply_to = Some(reply_subject)` AND header
    /// `reply-uri = "{protocol}://subject/{reply_subject}"` to avoid Wolverine's
    /// `NatsEnvelopeMapper` `ReplyTo` overwrite when `reply-uri` is absent.
    pub fn encode(
        &self,
        envelope: &Envelope,
        meta: &WolverineMetadata,
        reply_subject: Option<&str>,
    ) -> Result<WolverineNatsMessage, WolverineError> {
        let (wire_type, media, body) = self.binding.encode_wire_parts(envelope, meta, None)?;
        if body.is_empty() {
            return Err(WolverineError::Malformed);
        }

        let mut out_meta = meta.clone();
        out_meta.id = Some(envelope.id());
        out_meta.sent_at = Some(envelope.created_at());
        out_meta.message_type = Some(wire_type);
        out_meta.content_type = Some(media);
        if out_meta.accepted_content_types.is_empty() {
            out_meta
                .accepted_content_types
                .push("application/json".to_owned());
        }
        if let Some(reply) = reply_subject {
            if reply.is_empty() || reply.bytes().any(|b| b <= 0x20 || b == 0x7F) {
                return Err(WolverineError::Malformed);
            }
            out_meta.reply_uri = Some(
                WolverineEndpointUri::NatsSubject {
                    protocol: self.protocol.clone(),
                    subject: reply.to_owned(),
                }
                .to_string(),
            );
        }
        if let Some(dispatch) = envelope.dispatch() {
            if let Some(group) = dispatch.group() {
                out_meta.group_id = Some(group.as_str().to_owned());
            }
            if let Some(partition_key) = dispatch.partition_key() {
                out_meta.partition_key = Some(partition_key.to_owned());
            }
        }

        let raw_pairs = if self.v7_timestamps {
            out_meta.to_broker_headers_v7(true)?
        } else {
            out_meta.to_broker_headers(true)?
        };
        let mut headers = HeaderMap::new();
        for (key, value) in raw_pairs {
            if crate::jetstream::control_header(&key) {
                return Err(WolverineError::Reserved);
            }
            let clean = sanitize_nats_header_value(&value)?;
            headers.insert(key, clean);
        }

        Ok(WolverineNatsMessage {
            headers,
            body,
            msg_id: envelope.id().to_string(),
            reply_to: reply_subject.map(str::to_owned),
        })
    }

    /// Decodes raw `(key, value)` header pairs and payload bytes under
    /// Wolverine NATS/JetStream rules.
    ///
    /// Permits bare `'\n'` (multiline DLQ `exception-stack`), strictly rejects
    /// `'\r'` and `'\0'`, ignores `Nats-Schedule` control messages with a
    /// structured error, and preserves wire `reply_to` as fallback `reply-uri`
    /// when `"reply-uri"` is absent.
    pub fn decode_pairs<'a, I>(
        &self,
        reply_to: Option<&str>,
        raw_headers: I,
        body: &[u8],
        fallback_identity: Option<Uuid>,
        fallback_sent_at: Option<DateTime<Utc>>,
    ) -> Result<WolverineDecoded, WolverineError>
    where
        I: IntoIterator<Item = (&'a str, &'a str)>,
    {
        let mut pairs: Vec<(&'a str, &'a str)> = Vec::new();
        for (key, value) in raw_headers {
            if key.is_empty()
                || key.len() > 64
                || key.bytes().any(|b| !b.is_ascii_graphic() || b == b':')
            {
                return Err(WolverineError::Malformed);
            }
            if value.contains(['\r', '\0']) {
                return Err(WolverineError::Malformed);
            }
            if value.len() > crate::config::INTEROP_MAX_HEADER_VALUE_BYTES {
                return Err(WolverineError::Limits);
            }
            if key == "Nats-Schedule" {
                return Err(WolverineError::Unsupported);
            }
            pairs.push((key, value));
            if pairs.len() > crate::config::INTEROP_MAX_HEADERS {
                return Err(WolverineError::Limits);
            }
        }

        // Broker identity remains on the original delivery. Never turn a received
        // publication key into an instruction when forwarding the decoded sidecar.
        pairs.retain(|(key, _)| !key.eq_ignore_ascii_case("Nats-Msg-Id"));
        let mut meta = WolverineMetadata::from_wire_headers(
            pairs,
            WireTimestampMode::Broker,
            DuplicateHeaderPolicy::LastWins,
            self.binding.limits(),
        )?;

        if meta.reply_uri.is_none()
            && let Some(reply) = reply_to.filter(|s| !s.is_empty())
        {
            meta.reply_uri = Some(
                WolverineEndpointUri::NatsSubject {
                    protocol: self.protocol.clone(),
                    subject: reply.to_owned(),
                }
                .to_string(),
            );
        }

        if body.is_empty() && !meta.is_response {
            return Err(WolverineError::Malformed);
        }

        self.binding
            .decode_wire_parts(meta, None, body, fallback_identity, fallback_sent_at)
    }

    /// Decodes a [`HeaderMap`] and raw payload bytes.
    pub fn decode_header_map(
        &self,
        reply_to: Option<&str>,
        headers: Option<&HeaderMap>,
        body: &[u8],
        fallback_identity: Option<Uuid>,
        fallback_sent_at: Option<DateTime<Utc>>,
    ) -> Result<WolverineDecoded, WolverineError> {
        let mut pairs: Vec<(&str, &str)> = Vec::new();
        if let Some(map) = headers {
            for (name, values) in map.iter() {
                let key: &str = name.as_ref();
                for value in values {
                    pairs.push((key, value.as_str()));
                }
            }
        }
        self.decode_pairs(reply_to, pairs, body, fallback_identity, fallback_sent_at)
    }

    /// Decodes an incoming Core NATS [`CoreMessage`].
    pub fn decode_core(
        &self,
        message: &CoreMessage,
        fallback_identity: Option<Uuid>,
        fallback_sent_at: Option<DateTime<Utc>>,
    ) -> Result<WolverineDecoded, WolverineError> {
        self.decode_header_map(
            message.reply(),
            message.headers(),
            message.body(),
            fallback_identity,
            fallback_sent_at,
        )
    }

    /// Decodes an unsettled JetStream [`HeldMessage`] without settling it,
    /// optionally deriving exact `JetStreamMessageIdentity` UUIDv5 from `scope`.
    pub fn decode_held(
        &self,
        held: &HeldMessage,
        identity_scope: Option<&WolverineJetStreamIdentityScope>,
        fallback_sent_at: Option<DateTime<Utc>>,
    ) -> Result<WolverineDecoded, WolverineError> {
        let body = held.body_interop().map_err(|_| WolverineError::Limits)?;
        let fallback_id = identity_scope.map(|scope| scope.derive(held.position().sequence));
        self.decode_header_map(
            held.reply(),
            held.headers(),
            body,
            fallback_id,
            fallback_sent_at,
        )
    }

    /// Prepares a Wolverine JetStream DLQ copy from an original message:
    ///
    /// - Preserves original payload and every non-`"Nats-*"` header (retaining
    ///   lowercase `nats-*` diagnostics while stripping case-sensitive `Nats-*`).
    /// - Stamps `x-dlq-original-subject`, flat `DeadLetterQueueConstants.*`,
    ///   `original-destination = "{protocol}://subject/{subject}"`, and
    ///   `wolverine-protocol-version = "1.0"`.
    /// - Produces `dlq_msg_id = "{original_msg_id}.dead-letter"`.
    pub fn encode_dead_letter(
        &self,
        original_subject: &str,
        original_headers: Option<&HeaderMap>,
        original_body: &[u8],
        original_msg_id: &str,
        failure: WolverineNatsFailure<'_>,
    ) -> Result<(HeaderMap, String, Vec<u8>), WolverineError> {
        if original_subject.is_empty()
            || original_body.is_empty()
            || original_msg_id.is_empty()
            || failure.attempts == 0
            || failure.exception_type.is_empty()
            || failure.exception_type.len() > 1024
            || failure.message.len() > 8192
        {
            return Err(WolverineError::Malformed);
        }

        let dlq_override_keys = [
            "exception-type",
            "exception-message",
            "exception-stack",
            "failed-at",
            "original-destination",
            "attempts",
            DLQ_ORIGINAL_SUBJECT_HEADER,
            "time-to-send",
            "reply-uri",
            PROTOCOL_VERSION_KEY,
        ];

        let mut headers = HeaderMap::new();
        if let Some(existing) = original_headers {
            for (name, values) in existing.iter() {
                let key: &str = name.as_ref();
                if key.starts_with(CONTROL_HEADER_PREFIX) || dlq_override_keys.contains(&key) {
                    continue;
                }
                if let Some(last) = values.last() {
                    let clean = sanitize_nats_header_value(last.as_str())?;
                    headers.insert(key, clean);
                }
            }
        }

        let destination = WolverineEndpointUri::NatsSubject {
            protocol: self.protocol.clone(),
            subject: original_subject.to_owned(),
        }
        .to_string();
        let stack = sanitize_nats_header_value(&truncate_exception_stack(failure.stack))?;
        let message = sanitize_nats_header_value(failure.message)?;

        for (key, value) in [
            ("exception-type", failure.exception_type.to_owned()),
            ("exception-message", message),
            ("exception-stack", stack),
            ("failed-at", failure.failed_at_ms.to_string()),
            ("original-destination", destination),
            (DLQ_ORIGINAL_SUBJECT_HEADER, original_subject.to_owned()),
            ("attempts", failure.attempts.to_string()),
            (PROTOCOL_VERSION_KEY, PROTOCOL_VERSION_VALUE.to_owned()),
        ] {
            headers.insert(key, value);
        }

        Ok((
            headers,
            format!("{original_msg_id}.dead-letter"),
            original_body.to_vec(),
        ))
    }

    /// Validates an incoming NATS reply target (preferring wire `reply_to` when
    /// present for per-request `{replyBase}.{requestId:N}` subjects, otherwise
    /// `meta.reply_uri`) strictly against the binding's deny-by-default
    /// `ReplyUriAllowlist`.
    pub fn validate_reply_subject(
        &self,
        meta: &WolverineMetadata,
        wire_reply_to: Option<&str>,
    ) -> Result<String, WolverineError> {
        let candidate_uri = if let Some(reply) = wire_reply_to.filter(|s| !s.is_empty()) {
            WolverineEndpointUri::NatsSubject {
                protocol: self.protocol.clone(),
                subject: reply.to_owned(),
            }
            .to_string()
        } else {
            meta.reply_uri
                .clone()
                .ok_or(WolverineError::UnallowlistedReplyUri)?
        };
        let parsed = if self.protocol == "nats" {
            self.binding.validate_reply_uri(&candidate_uri)?
        } else {
            self.binding.reply_allowlist().validate_custom_str(
                &candidate_uri,
                raddle_serialization::wolverine::CustomSchemeKind::Nats,
            )?
        };
        match parsed {
            WolverineEndpointUri::NatsSubject { subject, .. } => Ok(subject),
            _ => Err(WolverineError::UnallowlistedReplyUri),
        }
    }
}

/// Bidirectional Core NATS & JetStream peer harness entrypoint matching
/// `Phase2.Brokers.Core --profile nats-core` and `--profile nats-jetstream`.
pub struct WolverineNatsPeer {
    codec: WolverineNatsCodec,
    identity_scope: Option<WolverineJetStreamIdentityScope>,
}

impl WolverineNatsPeer {
    /// Creates a peer harness around `codec` and optional JetStream UUIDv5 scope.
    pub fn new(
        codec: WolverineNatsCodec,
        identity_scope: Option<WolverineJetStreamIdentityScope>,
    ) -> Self {
        Self {
            codec,
            identity_scope,
        }
    }

    /// Borrows the underlying NATS Wolverine codec.
    pub fn codec(&self) -> &WolverineNatsCodec {
        &self.codec
    }

    /// Sends one Wolverine message over Core NATS (with optional dual
    /// `ReplyTo` + `reply-uri` for `R→W` requests).
    pub async fn send_core(
        &self,
        core: &Core,
        alias: &str,
        envelope: &Envelope,
        meta: &WolverineMetadata,
        reply_subject: Option<&str>,
    ) -> Result<(), Error> {
        let msg = self
            .codec
            .encode(envelope, meta, reply_subject)
            .map_err(|_| Error::Invalid("wolverine encode"))?;
        core.send_wolverine(alias, msg.reply_to.as_deref(), msg.headers, msg.body)
            .await
    }

    /// Receives at most one Core NATS message and decodes it.
    pub async fn receive_core(
        &self,
        receiver: &mut CoreReceiver,
        wait: Duration,
    ) -> Result<Option<Result<(CoreMessage, WolverineDecoded), (CoreMessage, WolverineError)>>, Error>
    {
        let Some(message) = receiver.receive(wait).await? else {
            return Ok(None);
        };
        match self.codec.decode_core(&message, None, None) {
            Ok(decoded) => Ok(Some(Ok((message, decoded)))),
            Err(err) => Ok(Some(Err((message, err)))),
        }
    }

    /// Validates the Core request reply subject (supporting allowlisted
    /// non-`_INBOX.` `wolverine.response.*` subjects) and sends a Wolverine reply.
    pub async fn respond_core_allowlisted(
        &self,
        request_message: &CoreMessage,
        request_meta: &WolverineMetadata,
        request_id: Uuid,
        reply_envelope: &Envelope,
    ) -> Result<(), Error> {
        let reply_subject = self
            .codec
            .validate_reply_subject(request_meta, request_message.reply())
            .map_err(|_| Error::Invalid("unallowlisted reply subject"))?;
        let reply_meta = WolverineMetadata::for_response(
            request_meta,
            request_id,
            reply_envelope.id(),
            reply_envelope.created_at(),
        );
        let msg = self
            .codec
            .encode(reply_envelope, &reply_meta, None)
            .map_err(|_| Error::Invalid("wolverine reply encode"))?;
        request_message
            .respond_wolverine(&reply_subject, msg.headers, msg.body)
            .await
    }

    /// Publishes with the original UUID unless the caller supplies a canonical
    /// `Nats-Msg-Id` in outbound metadata. Only direct JetStream sends opt in.
    pub async fn send_jetstream(
        &self,
        js: &JetStream,
        alias: &str,
        envelope: &Envelope,
        meta: &WolverineMetadata,
        reply_subject: Option<&str>,
    ) -> Result<Receipt, Error> {
        let mut outbound = meta.clone();
        let explicit = outbound.foreign_headers.remove("Nats-Msg-Id");
        let msg = self
            .codec
            .encode(envelope, &outbound, reply_subject)
            .map_err(|_| Error::Invalid("wolverine encode"))?;
        js.send_wolverine(
            alias,
            msg.headers,
            Some(explicit.unwrap_or(msg.msg_id)),
            msg.body,
        )
        .await
    }

    /// Schedules one Wolverine message natively on JetStream (`@at <rfc3339>`).
    #[allow(clippy::too_many_arguments)]
    pub async fn schedule_jetstream(
        &self,
        js: &JetStream,
        stream: &str,
        alias: &str,
        schedule_suffix: &str,
        envelope: &Envelope,
        meta: &WolverineMetadata,
        at: DateTime<Utc>,
    ) -> Result<ScheduleResult, Error> {
        let msg = self
            .codec
            .encode(envelope, meta, None)
            .map_err(|_| Error::Invalid("wolverine schedule encode"))?;
        js.schedule_wolverine(
            stream,
            alias,
            schedule_suffix,
            envelope.id(),
            at,
            msg.headers,
            msg.body,
        )
        .await
    }

    /// Receives at most one JetStream delivery and decodes it without settling.
    pub async fn receive_jetstream(
        &self,
        receiver: &mut Receiver,
        wait: Duration,
    ) -> Result<Option<Result<(HeldMessage, WolverineDecoded), (HeldMessage, WolverineError)>>, Error>
    {
        let Some(held) = receiver.receive(1, wait).await?.pop() else {
            return Ok(None);
        };
        match self
            .codec
            .decode_held(&held, self.identity_scope.as_ref(), None)
        {
            Ok(decoded) => Ok(Some(Ok((held, decoded)))),
            Err(err) => Ok(Some(Err((held, err)))),
        }
    }

    /// Sends a Wolverine reply for a JetStream request over Core NATS (matching
    /// `JetStreamPublisher`'s Core NATS reply transport rule).
    pub async fn reply_for_jetstream_via_core(
        &self,
        core: &Core,
        request_held: &HeldMessage,
        request_meta: &WolverineMetadata,
        request_id: Uuid,
        reply_envelope: &Envelope,
    ) -> Result<(), Error> {
        let reply_subject = self
            .codec
            .validate_reply_subject(request_meta, request_held.reply())
            .map_err(|_| Error::Invalid("unallowlisted reply subject"))?;
        let reply_meta = WolverineMetadata::for_response(
            request_meta,
            request_id,
            reply_envelope.id(),
            reply_envelope.created_at(),
        );
        let msg = self
            .codec
            .encode(reply_envelope, &reply_meta, None)
            .map_err(|_| Error::Invalid("wolverine reply encode"))?;
        core.send_wolverine_subject(&reply_subject, None, msg.headers, msg.body)
            .await
    }

    /// Forwards an unsettled JetStream delivery to an allowlisted DLQ route
    /// (stripping `Nats-*`, stamping `Nats-Msg-Id = "{orig}.dead-letter"` and
    /// flat failure headers) and terminates the original (`+TERM`) only after
    /// broker `PubAck`.
    pub async fn dead_letter_jetstream(
        &self,
        held: &mut HeldMessage,
        dlq_alias: &str,
        original_msg_id: &str,
        failure: WolverineNatsFailure<'_>,
    ) -> Result<Receipt, Error> {
        let body = held
            .body_interop()
            .map_err(|_| Error::Invalid("DLQ payload"))?;
        let (headers, dlq_msg_id, dlq_body) = self
            .codec
            .encode_dead_letter(
                held.subject(),
                held.headers(),
                body,
                original_msg_id,
                failure,
            )
            .map_err(|_| Error::Invalid("wolverine dlq encode"))?;
        held.dead_letter_wolverine(dlq_alias, headers, dlq_msg_id, dlq_body)
            .await
    }
}

/// Folds `\r\n` and `\r` to bare `\n` (matching `NatsHeaderValues.Sanitize`
/// GH-4860) and strictly rejects `\0`.
fn sanitize_nats_header_value(raw: &str) -> Result<String, WolverineError> {
    if raw.contains('\0') {
        return Err(WolverineError::Malformed);
    }
    let normalized = raw.replace("\r\n", "\n").replace('\r', "\n");
    if normalized.len() > crate::config::INTEROP_MAX_HEADER_VALUE_BYTES {
        return Err(WolverineError::Limits);
    }
    Ok(normalized)
}
