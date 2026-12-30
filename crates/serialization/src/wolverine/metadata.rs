//! Lossless foreign Wolverine V6.62.0 metadata sidecar and wire header mapping.
//!
//! `raddle::wire::Envelope::validate` intentionally enforces strict native
//! invariants (`Option<Uuid>` correlation/causation, `<= 32` lowercase headers,
//! `<= 2048`-byte values). Keeping foreign Wolverine fields in
//! [`WolverineMetadata`] preserves 100% lossless Wolverine fidelity (free-form
//! `correlation-id`, `conversation-id`, 8,207-char multiline `exception-stack`,
//! mixed-case and `> 32` headers) without weakening `Envelope::validate`.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use uuid::Uuid;

use super::binary::RawBinaryEnvelope;
use super::timestamp::{
    BooleanWireStyle, TimestampWireFormat, format_bool, format_timestamp,
    parse_binary_utc_timestamp, parse_bool, parse_broker_timestamp, parse_mqtt_timestamp,
    parse_rfc3339_utc,
};
use super::{WolverineError, WolverineLimits};

/// Wire header key carrying Wolverine's protocol version on broker mappers.
pub const PROTOCOL_VERSION_KEY: &str = "wolverine-protocol-version";

/// Current Wolverine V6.62.0 protocol version value.
pub const PROTOCOL_VERSION_VALUE: &str = "1.0";

/// Default Wolverine dead-letter queue/topic name (`DeadLetterQueueConstants.DefaultQueueName`).
pub const DEFAULT_DLQ_NAME: &str = "wolverine-dead-letter-queue";

/// Maximum stack trace character count before Wolverine appends `"... (truncated)"`.
pub const MAX_EXCEPTION_STACK_CHARS: usize = 8_192;

const TRUNCATED_SUFFIX: &str = "... (truncated)";

/// Exact 24 typed binary header keys in `EnvelopeSerializer.cs` (`abb9b9e2`)
/// write order.
pub const RESERVED_BINARY_HEADERS: [&str; 24] = [
    "source",
    "message-type",
    "reply-uri",
    "content-type",
    "correlation-id",
    "conversation-id",
    "destination",
    "saga-id",
    "parent-id",
    "tenant-id",
    "topic-name",
    "user-name",
    "accepted-content-types",
    "id",
    "reply-requested",
    "ack-requested",
    "is-response",
    "group-id",
    "deduplication-id",
    "partition-key",
    "time-to-send",
    "keep-until",
    "attempts",
    "deliver-by",
];

const DLQ_HEADER_KEYS: [&str; 9] = [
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

/// Returns `true` if `key` is one of Wolverine's 24 typed binary envelope headers.
pub fn is_reserved_binary_header(key: &str) -> bool {
    RESERVED_BINARY_HEADERS.contains(&key)
}

/// Truncates a diagnostic exception stack trace using Wolverine's exact
/// `DeadLetterQueueConstants.MaxStackTraceLength` rule (8,192 chars +
/// `"... (truncated)"` = 8,207 chars).
pub fn truncate_exception_stack(stack: &str) -> String {
    let mut chars = stack.chars();
    let prefix: String = chars.by_ref().take(MAX_EXCEPTION_STACK_CHARS).collect();
    if chars.next().is_some() {
        format!("{prefix}{TRUNCATED_SUFFIX}")
    } else {
        prefix
    }
}

/// Duplicate reserved header handling policy when parsing flat wire headers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DuplicateHeaderPolicy {
    /// Reject duplicate reserved headers (default for binary frames and strict mappers).
    RejectReserved,
    /// Last occurrence wins (matching Kafka record headers and MQTT 5 `UserProperties`).
    LastWins,
}

/// Timestamp decoding mode when parsing wire header pairs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum WireTimestampMode {
    /// Broker `EnvelopeMapper` headers (`%Y-%m-%d %H:%M:%S:%6f Z` then RFC 3339).
    Broker,
    /// Binary `EnvelopeSerializer` headers (`time-to-send`/`keep-until` without
    /// offset; `deliver-by`/`sent-at` RFC 3339).
    Binary,
    /// MQTT 5 `UserProperties` (RFC 3339, broker legacy, then invariant
    /// `MM/dd/yyyy HH:mm:ss +00:00`).
    Mqtt,
}

/// Flat dead-letter queue failure headers matching Wolverine's
/// `DeadLetterQueueConstants.StampFailureMetadata`.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct WolverineDlqHeaders {
    /// CLR or application exception type name (`exception-type`).
    pub exception_type: Option<String>,
    /// Diagnostic exception message (`exception-message`).
    pub exception_message: Option<String>,
    /// Diagnostic stack trace, up to 8,207 chars (`exception-stack`).
    pub exception_stack: Option<String>,
    /// Failure timestamp in Unix milliseconds (`failed-at`).
    pub failed_at_unix_ms: Option<i64>,
    /// Original endpoint URI (`original-destination`).
    pub original_destination: Option<String>,
    /// Original partition number for partitioned brokers (`original-partition`).
    pub original_partition: Option<i32>,
    /// Original broker offset (`original-offset`).
    pub original_offset: Option<i64>,
    /// Failure group classifier (`failure-group`).
    pub failure_group: Option<String>,
    /// Human-readable failure title (`failure-title`).
    pub failure_title: Option<String>,
}

impl WolverineDlqHeaders {
    /// Returns `true` if every DLQ field is `None`.
    pub fn is_empty(&self) -> bool {
        self.exception_type.is_none()
            && self.exception_message.is_none()
            && self.exception_stack.is_none()
            && self.failed_at_unix_ms.is_none()
            && self.original_destination.is_none()
            && self.original_partition.is_none()
            && self.original_offset.is_none()
            && self.failure_group.is_none()
            && self.failure_title.is_none()
    }
}

/// Foreign Wolverine envelope metadata retained alongside a validated
/// `raddle::wire::Envelope`.
///
/// None of `source`, `tenant_id`, `user_name`, `destination`, or `reply_uri`
/// confers authority; trusted origin and tenant must come exclusively from
/// local listener or connection configuration.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct WolverineMetadata {
    /// Message identity (`id`).
    pub id: Option<Uuid>,
    /// Wire message type alias (`message-type`).
    pub message_type: Option<String>,
    /// Payload MIME content type (`content-type`).
    pub content_type: Option<String>,
    /// Accepted response media types (`accepted-content-types`).
    pub accepted_content_types: Vec<String>,
    /// Original UTC send timestamp (`sent-at` or binary prefix).
    pub sent_at: Option<DateTime<Utc>>,
    /// Free-form correlation string (`correlation-id`, not coerced to `Uuid`).
    pub correlation_id: Option<String>,
    /// Conversation UUID matching original `request.id` on `CreateForResponse` (`conversation-id`).
    pub conversation_id: Option<Uuid>,
    /// Loose causation string header (`causation-id`).
    pub causation_id: Option<String>,
    /// Distributed trace / Activity parent identifier (`parent-id`).
    pub parent_id: Option<String>,
    /// Saga correlation identifier (`saga-id`).
    pub saga_id: Option<String>,
    /// Untrusted sender claim (`source`).
    pub source: Option<String>,
    /// Untrusted destination claim (`destination`).
    pub destination: Option<String>,
    /// Untrusted reply target URI (`reply-uri`); validate via `ReplyUriAllowlist` before use.
    pub reply_uri: Option<String>,
    /// Requested reply message type alias (`reply-requested`).
    pub reply_requested: Option<String>,
    /// Whether the sender requested an explicit acknowledgement (`ack-requested`).
    pub ack_requested: bool,
    /// Whether this envelope is a reply to a prior request (`is-response`).
    pub is_response: bool,
    /// Untrusted tenant claim (`tenant-id`); never overrides configured tenant authority.
    pub tenant_id: Option<String>,
    /// Untrusted user claim (`user-name`).
    pub user_name: Option<String>,
    /// Logical topic name (`topic-name`).
    pub topic_name: Option<String>,
    /// Logical group identifier (`group-id`), projected to/from `raddle::grouping::Dispatch`.
    pub group_id: Option<String>,
    /// Explicit partition key (`partition-key`), projected to/from `raddle::grouping::Dispatch`.
    pub partition_key: Option<String>,
    /// Deduplication identifier (`deduplication-id`).
    pub deduplication_id: Option<String>,
    /// Delivery attempt counter (`attempts`; omitted on wire when `0`).
    pub attempts: u32,
    /// Scheduled delivery timestamp (`time-to-send`).
    pub time_to_send: Option<DateTime<Utc>>,
    /// Message expiration deadline (`deliver-by`).
    pub deliver_by: Option<DateTime<Utc>>,
    /// Persistence retention cutoff (`keep-until`).
    pub keep_until: Option<DateTime<Utc>>,
    /// Structured flat DLQ metadata when present (`DeadLetterQueueConstants.*`).
    pub dlq: Option<WolverineDlqHeaders>,
    /// Retained custom/foreign headers (mixed-case, >2 KiB, bare-LF, or >32 entries).
    pub foreign_headers: BTreeMap<String, String>,
}

impl WolverineMetadata {
    /// Constructs response metadata matching Wolverine's `CreateForResponse`:
    /// preserves the request's free-form `correlation_id`, binds
    /// `conversation_id = Some(request_id)`, and sets `is_response = true`.
    pub fn for_response(
        request: &Self,
        request_id: Uuid,
        response_id: Uuid,
        sent_at: DateTime<Utc>,
    ) -> Self {
        Self {
            id: Some(response_id),
            sent_at: Some(sent_at),
            correlation_id: request.correlation_id.clone(),
            conversation_id: Some(request_id),
            is_response: true,
            ..Self::default()
        }
    }

    /// Returns `true` if `(key, value)` satisfies `raddle::wire::Envelope::validate`'s
    /// native header constraints (`[a-z0-9-]{1,64}`, `value.len() <= 2048`).
    pub fn is_valid_native_header(key: &str, value: &str) -> bool {
        !key.is_empty()
            && key.len() <= 64
            && key
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            && value.len() <= 2048
    }

    /// Serializes metadata into Wolverine's exact 24-key binary `EnvelopeSerializer`
    /// header sequence followed by sorted custom/DLQ headers.
    ///
    /// Empty strings, nil UUIDs, `false` booleans, and zero `attempts` are
    /// omitted. `sent-at` and `wolverine-protocol-version` are never emitted
    /// inside binary frames.
    pub fn to_binary_headers(&self) -> Result<Vec<(String, String)>, WolverineError> {
        let mut headers = Vec::new();
        push_non_empty(&mut headers, "source", self.source.as_deref());
        push_non_empty(&mut headers, "message-type", self.message_type.as_deref());
        push_non_empty(&mut headers, "reply-uri", self.reply_uri.as_deref());
        push_non_empty(&mut headers, "content-type", self.content_type.as_deref());
        push_non_empty(
            &mut headers,
            "correlation-id",
            self.correlation_id.as_deref(),
        );
        if let Some(conv) = self.conversation_id.filter(|u| !u.is_nil()) {
            headers.push(("conversation-id".to_owned(), conv.to_string()));
        }
        push_non_empty(&mut headers, "destination", self.destination.as_deref());
        push_non_empty(&mut headers, "saga-id", self.saga_id.as_deref());
        push_non_empty(&mut headers, "parent-id", self.parent_id.as_deref());
        push_non_empty(&mut headers, "tenant-id", self.tenant_id.as_deref());
        push_non_empty(&mut headers, "topic-name", self.topic_name.as_deref());
        push_non_empty(&mut headers, "user-name", self.user_name.as_deref());
        if !self.accepted_content_types.is_empty() {
            let joined: Vec<&str> = self
                .accepted_content_types
                .iter()
                .map(String::as_str)
                .filter(|s| !s.is_empty())
                .collect();
            if !joined.is_empty() {
                headers.push(("accepted-content-types".to_owned(), joined.join(",")));
            }
        }
        if let Some(id) = self.id.filter(|u| !u.is_nil()) {
            headers.push(("id".to_owned(), id.to_string()));
        }
        push_non_empty(
            &mut headers,
            "reply-requested",
            self.reply_requested.as_deref(),
        );
        if self.ack_requested {
            headers.push((
                "ack-requested".to_owned(),
                format_bool(true, BooleanWireStyle::BinaryCapitalized).to_owned(),
            ));
        }
        if self.is_response {
            headers.push((
                "is-response".to_owned(),
                format_bool(true, BooleanWireStyle::BinaryCapitalized).to_owned(),
            ));
        }
        push_non_empty(&mut headers, "group-id", self.group_id.as_deref());
        push_non_empty(
            &mut headers,
            "deduplication-id",
            self.deduplication_id.as_deref(),
        );
        push_non_empty(&mut headers, "partition-key", self.partition_key.as_deref());
        if let Some(ts) = self.time_to_send {
            headers.push((
                "time-to-send".to_owned(),
                format_timestamp(ts, TimestampWireFormat::BinaryUtcNoOffset),
            ));
        }
        if let Some(ts) = self.keep_until {
            headers.push((
                "keep-until".to_owned(),
                format_timestamp(ts, TimestampWireFormat::BinaryUtcNoOffset),
            ));
        }
        if self.attempts > 0 {
            headers.push(("attempts".to_owned(), self.attempts.to_string()));
        }
        if let Some(ts) = self.deliver_by {
            headers.push((
                "deliver-by".to_owned(),
                format_timestamp(ts, TimestampWireFormat::Rfc3339RoundTrip),
            ));
        }
        self.append_custom_and_dlq_headers(&mut headers)?;
        Ok(headers)
    }

    /// Builds a [`RawBinaryEnvelope`] from this metadata, explicit `sent_at`,
    /// and raw payload bytes.
    pub fn to_raw_binary_envelope(
        &self,
        sent_at: DateTime<Utc>,
        body: Vec<u8>,
    ) -> Result<RawBinaryEnvelope, WolverineError> {
        Ok(RawBinaryEnvelope {
            sent_at,
            headers: self.to_binary_headers()?,
            body,
        })
    }

    /// Serializes metadata into Wolverine broker `EnvelopeMapper` text headers:
    /// lowercase `"true"` booleans, `yyyy-MM-dd HH:mm:ss:ffffff Z` timestamps,
    /// optional `wolverine-protocol-version = "1.0"` (true for RabbitMQ/Kafka/
    /// Redis/NATS/PubSub/SQS/SNS/ASB; false for MQTT), and never null/empty
    /// reserved headers.
    pub fn to_broker_headers(
        &self,
        include_protocol_version: bool,
    ) -> Result<Vec<(String, String)>, WolverineError> {
        self.broker_headers(
            include_protocol_version,
            TimestampWireFormat::BrokerTransportHeader,
        )
    }

    /// Write V7 UTC round-trip `sent-at`, `time-to-send` and `deliver-by`.
    /// All other fields retain the legacy broker representation.
    pub fn to_broker_headers_v7(
        &self,
        include_protocol_version: bool,
    ) -> Result<Vec<(String, String)>, WolverineError> {
        self.broker_headers(
            include_protocol_version,
            TimestampWireFormat::BrokerDateTimeOffset,
        )
    }

    fn broker_headers(
        &self,
        include_protocol_version: bool,
        timestamp: TimestampWireFormat,
    ) -> Result<Vec<(String, String)>, WolverineError> {
        let mut headers = Vec::new();
        if include_protocol_version {
            headers.push((
                PROTOCOL_VERSION_KEY.to_owned(),
                PROTOCOL_VERSION_VALUE.to_owned(),
            ));
        }
        if let Some(id) = self.id.filter(|u| !u.is_nil()) {
            headers.push(("id".to_owned(), id.to_string()));
        }
        push_non_empty(&mut headers, "message-type", self.message_type.as_deref());
        push_non_empty(&mut headers, "content-type", self.content_type.as_deref());
        if let Some(ts) = self.sent_at {
            headers.push(("sent-at".to_owned(), format_timestamp(ts, timestamp)));
        }
        push_non_empty(&mut headers, "source", self.source.as_deref());
        push_non_empty(&mut headers, "destination", self.destination.as_deref());
        push_non_empty(&mut headers, "reply-uri", self.reply_uri.as_deref());
        push_non_empty(
            &mut headers,
            "reply-requested",
            self.reply_requested.as_deref(),
        );
        push_non_empty(
            &mut headers,
            "correlation-id",
            self.correlation_id.as_deref(),
        );
        if let Some(conv) = self.conversation_id.filter(|u| !u.is_nil()) {
            headers.push(("conversation-id".to_owned(), conv.to_string()));
        }
        push_non_empty(&mut headers, "parent-id", self.parent_id.as_deref());
        push_non_empty(&mut headers, "saga-id", self.saga_id.as_deref());
        push_non_empty(&mut headers, "tenant-id", self.tenant_id.as_deref());
        push_non_empty(&mut headers, "user-name", self.user_name.as_deref());
        push_non_empty(&mut headers, "topic-name", self.topic_name.as_deref());
        push_non_empty(&mut headers, "group-id", self.group_id.as_deref());
        push_non_empty(&mut headers, "partition-key", self.partition_key.as_deref());
        push_non_empty(
            &mut headers,
            "deduplication-id",
            self.deduplication_id.as_deref(),
        );
        if !self.accepted_content_types.is_empty() {
            let joined: Vec<&str> = self
                .accepted_content_types
                .iter()
                .map(String::as_str)
                .filter(|s| !s.is_empty())
                .collect();
            if !joined.is_empty() {
                headers.push(("accepted-content-types".to_owned(), joined.join(",")));
            }
        }
        if self.ack_requested {
            headers.push((
                "ack-requested".to_owned(),
                format_bool(true, BooleanWireStyle::BrokerLowercase).to_owned(),
            ));
        }
        if self.is_response {
            headers.push((
                "is-response".to_owned(),
                format_bool(true, BooleanWireStyle::BrokerLowercase).to_owned(),
            ));
        }
        if self.attempts > 0 {
            headers.push(("attempts".to_owned(), self.attempts.to_string()));
        }
        if let Some(ts) = self.time_to_send {
            headers.push(("time-to-send".to_owned(), format_timestamp(ts, timestamp)));
        }
        if let Some(ts) = self.deliver_by {
            headers.push(("deliver-by".to_owned(), format_timestamp(ts, timestamp)));
        }
        if let Some(ts) = self.keep_until {
            headers.push((
                "keep-until".to_owned(),
                format_timestamp(ts, TimestampWireFormat::BrokerTransportHeader),
            ));
        }
        self.append_custom_and_dlq_headers(&mut headers)?;
        Ok(headers)
    }

    /// Parses [`WolverineMetadata`] from a decoded [`RawBinaryEnvelope`],
    /// taking `sent_at` from the leading binary timestamp.
    pub fn from_binary_envelope(
        frame: &RawBinaryEnvelope,
        limits: WolverineLimits,
    ) -> Result<Self, WolverineError> {
        let dup_policy = if limits.binary.reject_duplicate_reserved {
            DuplicateHeaderPolicy::RejectReserved
        } else {
            DuplicateHeaderPolicy::LastWins
        };
        let mut meta = Self::from_wire_headers(
            frame.headers.iter().map(|(k, v)| (k.as_str(), v.as_str())),
            WireTimestampMode::Binary,
            dup_policy,
            limits,
        )?;
        meta.sent_at = Some(frame.sent_at);
        Ok(meta)
    }

    /// Parses [`WolverineMetadata`] from flat wire `(key, value)` pairs.
    ///
    /// Strips `wolverine-protocol-version` (`"1.0"`, failing closed on unknown
    /// versions) so list-backed transports never duplicate it on DLQ or resend.
    pub fn from_wire_headers<'a, I>(
        headers: I,
        timestamp_mode: WireTimestampMode,
        duplicate_policy: DuplicateHeaderPolicy,
        limits: WolverineLimits,
    ) -> Result<Self, WolverineError>
    where
        I: IntoIterator<Item = (&'a str, &'a str)>,
    {
        limits.validate()?;
        let mut meta = Self::default();
        let mut seen_reserved: BTreeSet<&'a str> = BTreeSet::new();
        let mut dlq = WolverineDlqHeaders::default();

        for (key, value) in headers {
            if key.is_empty() {
                return Err(WolverineError::Malformed);
            }
            if key.len() > limits.max_foreign_header_key_bytes
                || value.len() > limits.max_foreign_header_value_bytes
            {
                return Err(WolverineError::Limits);
            }

            if key == PROTOCOL_VERSION_KEY {
                if value != PROTOCOL_VERSION_VALUE {
                    return Err(WolverineError::Unsupported);
                }
                continue;
            }

            if is_reserved_wire_key(key)
                && duplicate_policy == DuplicateHeaderPolicy::RejectReserved
                && !seen_reserved.insert(key)
            {
                return Err(WolverineError::Reserved);
            }

            match key {
                "source" => meta.source = non_empty(value),
                "message-type" => meta.message_type = non_empty(value),
                "reply-uri" => meta.reply_uri = non_empty(value),
                "content-type" => meta.content_type = non_empty(value),
                "correlation-id" => meta.correlation_id = non_empty(value),
                "conversation-id" => {
                    if value.is_empty() {
                        meta.conversation_id = None;
                    } else {
                        let parsed =
                            Uuid::parse_str(value).map_err(|_| WolverineError::Malformed)?;
                        meta.conversation_id = if parsed.is_nil() { None } else { Some(parsed) };
                    }
                }
                "destination" => meta.destination = non_empty(value),
                "saga-id" => meta.saga_id = non_empty(value),
                "parent-id" => meta.parent_id = non_empty(value),
                "tenant-id" => meta.tenant_id = non_empty(value),
                "topic-name" => meta.topic_name = non_empty(value),
                "user-name" => meta.user_name = non_empty(value),
                "accepted-content-types" => {
                    meta.accepted_content_types = value
                        .split(',')
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned)
                        .collect();
                }
                "id" => {
                    let parsed = Uuid::parse_str(value).map_err(|_| WolverineError::Malformed)?;
                    if parsed.is_nil() {
                        return Err(WolverineError::Malformed);
                    }
                    meta.id = Some(parsed);
                }
                "reply-requested" => meta.reply_requested = non_empty(value),
                "ack-requested" => meta.ack_requested = parse_bool(value)?,
                "is-response" => meta.is_response = parse_bool(value)?,
                "group-id" => meta.group_id = non_empty(value),
                "deduplication-id" => meta.deduplication_id = non_empty(value),
                "partition-key" => meta.partition_key = non_empty(value),
                "time-to-send" => {
                    meta.time_to_send = Some(parse_timestamp_for_key(key, value, timestamp_mode)?);
                }
                "keep-until" => {
                    meta.keep_until = Some(parse_timestamp_for_key(key, value, timestamp_mode)?);
                }
                "deliver-by" => {
                    meta.deliver_by = Some(parse_timestamp_for_key(key, value, timestamp_mode)?);
                }
                "sent-at" => {
                    meta.sent_at = Some(parse_timestamp_for_key(key, value, timestamp_mode)?);
                }
                "attempts" => {
                    meta.attempts = value
                        .parse::<u32>()
                        .map_err(|_| WolverineError::Malformed)?;
                }
                "causation-id" => meta.causation_id = non_empty(value),
                "exception-type" => dlq.exception_type = non_empty(value),
                "exception-message" => dlq.exception_message = non_empty(value),
                "exception-stack" => dlq.exception_stack = non_empty(value),
                "failed-at" => {
                    dlq.failed_at_unix_ms = Some(
                        value
                            .parse::<i64>()
                            .map_err(|_| WolverineError::Malformed)?,
                    );
                }
                "original-destination" => dlq.original_destination = non_empty(value),
                "original-partition" => {
                    dlq.original_partition = Some(
                        value
                            .parse::<i32>()
                            .map_err(|_| WolverineError::Malformed)?,
                    );
                }
                "original-offset" => {
                    dlq.original_offset = Some(
                        value
                            .parse::<i64>()
                            .map_err(|_| WolverineError::Malformed)?,
                    );
                }
                "failure-group" => dlq.failure_group = non_empty(value),
                "failure-title" => dlq.failure_title = non_empty(value),
                _ => {
                    if !meta.foreign_headers.contains_key(key)
                        && meta.foreign_headers.len() >= limits.max_foreign_headers
                    {
                        return Err(WolverineError::Limits);
                    }
                    meta.foreign_headers
                        .insert(key.to_owned(), value.to_owned());
                }
            }
        }

        if !dlq.is_empty() {
            meta.dlq = Some(dlq);
        }
        Ok(meta)
    }

    fn append_custom_and_dlq_headers(
        &self,
        headers: &mut Vec<(String, String)>,
    ) -> Result<(), WolverineError> {
        let mut extras: BTreeMap<String, String> = BTreeMap::new();
        for (key, value) in &self.foreign_headers {
            if key.is_empty() {
                return Err(WolverineError::Malformed);
            }
            if is_reserved_wire_key(key)
                || key == PROTOCOL_VERSION_KEY
                || DLQ_HEADER_KEYS.contains(&key.as_str())
                || key == "causation-id"
            {
                continue;
            }
            extras.insert(key.clone(), value.clone());
        }
        if let Some(causation) = self.causation_id.as_deref().filter(|s| !s.is_empty()) {
            extras.insert("causation-id".to_owned(), causation.to_owned());
        }
        if let Some(dlq) = &self.dlq {
            insert_opt(&mut extras, "exception-type", dlq.exception_type.as_deref());
            insert_opt(
                &mut extras,
                "exception-message",
                dlq.exception_message.as_deref(),
            );
            if let Some(stack) = dlq.exception_stack.as_deref().filter(|s| !s.is_empty()) {
                extras.insert(
                    "exception-stack".to_owned(),
                    truncate_exception_stack(stack),
                );
            }
            if let Some(failed_at) = dlq.failed_at_unix_ms {
                extras.insert("failed-at".to_owned(), failed_at.to_string());
            }
            insert_opt(
                &mut extras,
                "original-destination",
                dlq.original_destination.as_deref(),
            );
            if let Some(partition) = dlq.original_partition {
                extras.insert("original-partition".to_owned(), partition.to_string());
            }
            if let Some(offset) = dlq.original_offset {
                extras.insert("original-offset".to_owned(), offset.to_string());
            }
            insert_opt(&mut extras, "failure-group", dlq.failure_group.as_deref());
            insert_opt(&mut extras, "failure-title", dlq.failure_title.as_deref());
        }
        headers.extend(extras);
        Ok(())
    }
}

fn is_reserved_wire_key(key: &str) -> bool {
    is_reserved_binary_header(key) || key == "sent-at"
}

fn parse_timestamp_for_key(
    key: &str,
    value: &str,
    mode: WireTimestampMode,
) -> Result<DateTime<Utc>, WolverineError> {
    match mode {
        WireTimestampMode::Broker => parse_broker_timestamp(value),
        WireTimestampMode::Binary => match key {
            "time-to-send" | "keep-until" => parse_binary_utc_timestamp(value),
            _ => parse_rfc3339_utc(value),
        },
        WireTimestampMode::Mqtt => parse_mqtt_timestamp(value),
    }
}

fn non_empty(value: &str) -> Option<String> {
    if value.is_empty() {
        None
    } else {
        Some(value.to_owned())
    }
}

fn push_non_empty(headers: &mut Vec<(String, String)>, key: &str, value: Option<&str>) {
    if let Some(v) = value.filter(|s| !s.is_empty()) {
        headers.push((key.to_owned(), v.to_owned()));
    }
}

fn insert_opt(map: &mut BTreeMap<String, String>, key: &str, value: Option<&str>) {
    if let Some(v) = value.filter(|s| !s.is_empty()) {
        map.insert(key.to_owned(), v.to_owned());
    }
}
