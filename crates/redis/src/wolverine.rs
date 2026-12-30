//! Opt-in Wolverine V6.62.0 Redis Streams wire adapter and bidirectional peer
//! harness entrypoint (`feature = "wolverine-interop"`).
//!
//! Native Raddle Redis Streams framing (`body` + `message-id`) and fenced Lua
//! settlement remain unchanged. Wire fields (`wolverine-tenant-id`,
//! `wolverine-source`, `wolverine-reply-uri`, `wolverine-redis-entry-id`)
//! never confer authentication, tenant authority, or stream-entry identity.

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use raddle::transport::{Transport, TransportError};
use raddle::wire::Envelope;
use raddle_serialization::wolverine::identity::redis_stream_entry_identity;
use raddle_serialization::wolverine::metadata::{
    DuplicateHeaderPolicy, PROTOCOL_VERSION_KEY, PROTOCOL_VERSION_VALUE, WireTimestampMode,
    WolverineDlqHeaders, WolverineMetadata, truncate_exception_stack,
};
use raddle_serialization::wolverine::uri::WolverineEndpointUri;
use raddle_serialization::wolverine::{WolverineDecoded, WolverineEndpointBinding, WolverineError};
use uuid::Uuid;

use crate::{Broker, Error, HeldMessage, Receipt, Receiver};

pub(crate) mod temporary;
pub use temporary::{PendingReply, TemporaryReply};

/// Wolverine Redis Streams raw payload field name (never Raddle's `"body"`).
pub const BODY_FIELD: &str = "payload";

/// Case-sensitive prefix applied to every outgoing Wolverine Redis Streams
/// metadata field (including `"wolverine-wolverine-protocol-version"`).
pub const FIELD_PREFIX: &str = "wolverine-";

/// Exact double-prefixed protocol marker emitted by `RedisEnvelopeMapper.cs`.
pub const PROTOCOL_VERSION_FIELD: &str = "wolverine-wolverine-protocol-version";

/// Unprefixed binary envelope field written by `RedisStreamListener.MoveToErrorsAsync`.
pub const BINARY_ENVELOPE_FIELD: &str = "envelope";

/// Incoming diagnostic header populated solely from the real Redis entry ID
/// and suppressed on outgoing sends.
pub const REDIS_ENTRY_ID_HEADER: &str = "redis-entry-id";

/// Deterministic `RedisStreamEntryIdentity` UUIDv5 scope
/// (`8d2f3c1e-6b0a-4f7e-9a51-2c4e7d90b3a6`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WolverineRedisIdentityScope {
    /// Broker protocol/name (default `"redis"`).
    pub broker: String,
    /// Optional configured tenant identifier (never read from wire fields).
    pub tenant_id: Option<String>,
    /// Logical Redis database index (e.g. `0`).
    pub database_id: i32,
    /// Configured Redis consumer group name.
    pub consumer_group: String,
}

impl WolverineRedisIdentityScope {
    /// Derives the exact Wolverine V6.62.0 `RedisStreamEntryIdentity` UUIDv5
    /// for `(stream_key, entry_id)`.
    pub fn derive(&self, stream_key: &str, entry_id: &str) -> Uuid {
        redis_stream_entry_identity(
            &self.broker,
            self.tenant_id.as_deref(),
            self.database_id,
            &self.consumer_group,
            stream_key,
            entry_id,
        )
    }
}

/// Owned Redis Streams field-value list ready for `XADD`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WolverineRedisEntry {
    /// Name of the primary payload field (`"payload"` or `"envelope"`).
    pub body_field: &'static str,
    /// Unique Redis stream `(field, value)` pairs.
    pub fields: Vec<(String, Vec<u8>)>,
}

impl WolverineRedisEntry {
    /// Borrows the fields as `(&str, &[u8])` slices for [`Broker::send_wolverine_fields`].
    pub fn as_slices(&self) -> Vec<(&str, &[u8])> {
        self.fields
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_slice()))
            .collect()
    }
}

/// Locally observed handler failure metadata for Wolverine Redis Streams DLQ
/// encoding.
#[derive(Clone, Copy, Debug)]
pub struct WolverineRedisFailure<'a> {
    /// Exception or error type name.
    pub exception_type: &'a str,
    /// Diagnostic failure message.
    pub message: &'a str,
    /// Stack trace text (truncated to 8,192 characters).
    pub stack: &'a str,
    /// Failure timestamp in Unix milliseconds.
    pub failed_at_ms: i64,
    /// Total processing attempts, including this failure.
    pub attempts: u32,
}

/// Bidirectional Wolverine V6.62.0 Redis Streams wire codec matching
/// `RedisEnvelopeMapper.cs` (`c4c4a889`) and `RedisStreamListener.cs` (`93848d63`).
#[derive(Clone)]
pub struct WolverineRedisCodec {
    binding: Arc<WolverineEndpointBinding>,
}

impl WolverineRedisCodec {
    /// Constructs a codec around an explicit [`WolverineEndpointBinding`].
    pub fn new(binding: Arc<WolverineEndpointBinding>) -> Self {
        Self { binding }
    }

    /// Borrows the underlying endpoint binding.
    pub fn binding(&self) -> &WolverineEndpointBinding {
        &self.binding
    }

    /// Encodes a validated canonical envelope and metadata sidecar into
    /// `"payload"` + `"wolverine-*"` stream fields (including double-prefixed
    /// `"wolverine-wolverine-protocol-version" = "1.0"` and suppressing
    /// `"redis-entry-id"`).
    pub fn encode(
        &self,
        envelope: &Envelope,
        meta: &WolverineMetadata,
    ) -> Result<WolverineRedisEntry, WolverineError> {
        let mut outgoing = meta.clone();
        if outgoing.correlation_id.is_none() {
            outgoing.correlation_id = envelope.correlation_id().map(|id| id.to_string());
        }
        if outgoing.parent_id.is_none() {
            outgoing.parent_id = envelope.causation_id().map(|id| id.to_string());
        }
        self.encode_fields(envelope, outgoing)
    }

    // Responses and dead letters carry their own protocol metadata.
    fn encode_fields(
        &self,
        envelope: &Envelope,
        mut out_meta: WolverineMetadata,
    ) -> Result<WolverineRedisEntry, WolverineError> {
        let (wire_type, media, body) = self.binding.encode_wire_parts(envelope, &out_meta, None)?;
        out_meta.id = Some(envelope.id());
        out_meta.sent_at = Some(envelope.created_at());
        out_meta.message_type = Some(wire_type);
        out_meta.content_type = Some(media);
        if out_meta.accepted_content_types.is_empty() {
            out_meta
                .accepted_content_types
                .push("application/json".to_owned());
        }
        out_meta.foreign_headers.remove(REDIS_ENTRY_ID_HEADER);
        if let Some(dispatch) = envelope.dispatch() {
            if let Some(group) = dispatch.group() {
                out_meta.group_id = Some(group.as_str().to_owned());
            }
            if let Some(partition_key) = dispatch.partition_key() {
                out_meta.partition_key = Some(partition_key.to_owned());
            }
        }

        let headers = out_meta.to_broker_headers(true)?;
        let mut fields = Vec::with_capacity(headers.len() + 1);
        fields.push((BODY_FIELD.to_owned(), body));
        for (key, value) in headers {
            if key == REDIS_ENTRY_ID_HEADER {
                continue;
            }
            fields.push((format!("{FIELD_PREFIX}{key}"), value.into_bytes()));
        }

        Ok(WolverineRedisEntry {
            body_field: BODY_FIELD,
            fields,
        })
    }

    /// Decodes Redis stream fields (`"payload"` + `"wolverine-*"`) into a
    /// [`WolverineDecoded`] disposition.
    ///
    /// - Rejects entries missing `"payload"` (including Raddle native `"body"` entries).
    /// - Strips exactly one case-sensitive `"wolverine-"` prefix and ignores
    ///   non-`"wolverine-*"` metadata fields.
    /// - Ignores any wire-injected `"wolverine-redis-entry-id"` and stamps
    ///   `foreign_headers["redis-entry-id"] = entry_id` from the real broker ID.
    /// - Derives `RedisStreamEntryIdentity` UUIDv5 when `wolverine-id` is absent.
    pub fn decode_fields(
        &self,
        stream_key: &str,
        entry_id: &str,
        fields: &[(&str, &[u8])],
        identity_scope: Option<&WolverineRedisIdentityScope>,
        fallback_sent_at: Option<DateTime<Utc>>,
    ) -> Result<WolverineDecoded, WolverineError> {
        let mut payload: Option<&[u8]> = None;
        let mut pairs: Vec<(&str, &str)> = Vec::new();

        for &(name, value) in fields {
            if name == BODY_FIELD {
                payload = Some(value);
                continue;
            }
            let Some(stripped) = name.strip_prefix(FIELD_PREFIX) else {
                continue;
            };
            if stripped == REDIS_ENTRY_ID_HEADER {
                // Wire-injected redis-entry-id never overrides real broker entry ID.
                continue;
            }
            let text = std::str::from_utf8(value).map_err(|_| WolverineError::Malformed)?;
            pairs.push((stripped, text));
        }

        let body = payload.ok_or(WolverineError::Malformed)?;
        let mut meta = WolverineMetadata::from_wire_headers(
            pairs,
            WireTimestampMode::Broker,
            DuplicateHeaderPolicy::LastWins,
            self.binding.limits(),
        )?;
        if !entry_id.is_empty() {
            meta.foreign_headers
                .insert(REDIS_ENTRY_ID_HEADER.to_owned(), entry_id.to_owned());
        }

        let fallback_id = identity_scope.map(|scope| scope.derive(stream_key, entry_id));
        self.binding
            .decode_wire_parts(meta, None, body, fallback_id, fallback_sent_at)
    }

    /// Decodes an unsettled [`HeldMessage`] under the 64-field / 16 KiB interop
    /// budget without settling it.
    pub fn decode_held(
        &self,
        held: &HeldMessage,
        identity_scope: Option<&WolverineRedisIdentityScope>,
        fallback_sent_at: Option<DateTime<Utc>>,
    ) -> Result<WolverineDecoded, WolverineError> {
        let native = held
            .native_interop_fields(BODY_FIELD)
            .map_err(|_| WolverineError::Limits)?;
        let fields: Vec<(&str, &[u8])> = native.iter().collect();
        self.decode_fields(
            held.stream(),
            held.id(),
            &fields,
            identity_scope,
            fallback_sent_at,
        )
    }

    /// Encodes one envelope into Wolverine's binary `EnvelopeSerializer` single
    /// frame for the `{StreamKey}:scheduled` sorted set.
    pub fn encode_scheduled_binary(
        &self,
        envelope: &Envelope,
        meta: &WolverineMetadata,
    ) -> Result<Vec<u8>, WolverineError> {
        self.binding.encode_binary_single(envelope, meta, None)
    }

    /// Decodes one Wolverine binary `EnvelopeSerializer` single frame read from
    /// `{StreamKey}:scheduled`.
    pub fn decode_scheduled_binary(
        &self,
        bytes: &[u8],
    ) -> Result<WolverineDecoded, WolverineError> {
        self.binding.decode_binary_single(bytes)
    }

    /// Encodes a Redis DLQ entry matching `RedisStreamListener.MoveToErrorsAsync`
    /// (`"envelope"` binary `EnvelopeSerializer` frame + flat failure fields).
    pub fn encode_dlq_binary_entry(
        &self,
        envelope: &Envelope,
        meta: &WolverineMetadata,
        database_id: i32,
        source_stream: &str,
        failure: WolverineRedisFailure<'_>,
    ) -> Result<WolverineRedisEntry, WolverineError> {
        validate_failure(source_stream, failure)?;
        let wire_type = self
            .binding
            .aliases()
            .resolve_outgoing(envelope.contract(), envelope.version())?
            .to_owned();
        let binary = self.binding.encode_binary_single(envelope, meta, None)?;
        let destination = WolverineEndpointUri::RedisStream {
            db: database_id,
            stream_key: source_stream.to_owned(),
        }
        .to_string();

        let fields = vec![
            (BINARY_ENVELOPE_FIELD.to_owned(), binary),
            (
                "exception-type".to_owned(),
                failure.exception_type.as_bytes().to_vec(),
            ),
            (
                "exception-message".to_owned(),
                failure.message.as_bytes().to_vec(),
            ),
            (
                "exception-stack".to_owned(),
                truncate_exception_stack(failure.stack).into_bytes(),
            ),
            (
                "failed-at".to_owned(),
                failure.failed_at_ms.to_string().into_bytes(),
            ),
            ("original-destination".to_owned(), destination.into_bytes()),
            ("message-type".to_owned(), wire_type.into_bytes()),
            (
                "envelope-id".to_owned(),
                envelope.id().to_string().into_bytes(),
            ),
            (
                "attempts".to_owned(),
                failure.attempts.to_string().into_bytes(),
            ),
        ];

        Ok(WolverineRedisEntry {
            body_field: BINARY_ENVELOPE_FIELD,
            fields,
        })
    }

    /// Decodes a `RedisStreamListener.MoveToErrorsAsync` binary DLQ entry
    /// (`"envelope"` field + flat diagnostic fields).
    pub fn decode_dlq_binary_entry(
        &self,
        fields: &[(&str, &[u8])],
    ) -> Result<(WolverineDecoded, WolverineDlqHeaders), WolverineError> {
        let mut raw_binary: Option<&[u8]> = None;
        let mut dlq = WolverineDlqHeaders::default();
        for &(name, value) in fields {
            if name == BINARY_ENVELOPE_FIELD {
                raw_binary = Some(value);
                continue;
            }
            let text = std::str::from_utf8(value).map_err(|_| WolverineError::Malformed)?;
            match name {
                "exception-type" => dlq.exception_type = Some(text.to_owned()),
                "exception-message" => dlq.exception_message = Some(text.to_owned()),
                "exception-stack" => dlq.exception_stack = Some(text.to_owned()),
                "failed-at" => {
                    dlq.failed_at_unix_ms =
                        Some(text.parse::<i64>().map_err(|_| WolverineError::Malformed)?);
                }
                "original-destination" => dlq.original_destination = Some(text.to_owned()),
                _ => {}
            }
        }
        let binary = raw_binary.ok_or(WolverineError::Malformed)?;
        let decoded = self.binding.decode_binary_single(binary)?;
        Ok((decoded, dlq))
    }

    /// Encodes a Redis DLQ entry matching `TryBuildDeadLetterSender`
    /// (`"payload"` + `"wolverine-*"` with stamped flat failure headers).
    pub fn encode_dlq_stream_entry(
        &self,
        envelope: &Envelope,
        meta: &WolverineMetadata,
        database_id: i32,
        source_stream: &str,
        failure: WolverineRedisFailure<'_>,
    ) -> Result<WolverineRedisEntry, WolverineError> {
        validate_failure(source_stream, failure)?;
        let mut dlq_meta = meta.clone();
        dlq_meta.attempts = failure.attempts;
        dlq_meta.reply_uri = None;
        dlq_meta.dlq = Some(WolverineDlqHeaders {
            exception_type: Some(failure.exception_type.to_owned()),
            exception_message: Some(failure.message.to_owned()),
            exception_stack: Some(truncate_exception_stack(failure.stack)),
            failed_at_unix_ms: Some(failure.failed_at_ms),
            original_destination: Some(
                WolverineEndpointUri::RedisStream {
                    db: database_id,
                    stream_key: source_stream.to_owned(),
                }
                .to_string(),
            ),
            ..WolverineDlqHeaders::default()
        });
        // Ensure protocol version header is never duplicated via foreign_headers.
        dlq_meta.foreign_headers.remove(PROTOCOL_VERSION_KEY);
        let entry = self.encode_fields(envelope, dlq_meta)?;
        debug_assert!(
            entry
                .fields
                .iter()
                .any(|(k, v)| k == PROTOCOL_VERSION_FIELD && v == PROTOCOL_VERSION_VALUE.as_bytes())
        );
        Ok(entry)
    }

    /// Validates `meta.reply_uri` against the allowlist and checks that the
    /// database index matches `expected_db`.
    pub fn validate_reply_stream(
        &self,
        meta: &WolverineMetadata,
        expected_db: i32,
    ) -> Result<String, WolverineError> {
        let raw = meta
            .reply_uri
            .as_deref()
            .ok_or(WolverineError::UnallowlistedReplyUri)?;
        match self.binding.validate_reply_uri(raw)? {
            WolverineEndpointUri::RedisStream { db, stream_key } if db == expected_db => {
                Ok(stream_key)
            }
            _ => Err(WolverineError::UnallowlistedReplyUri),
        }
    }
}

/// MessageBus publisher using Wolverine fields on the broker's configured routes.
/// The broker's native `Transport` implementation still uses Raddle framing.
pub struct WolverinePublisher {
    broker: Broker,
    peer: WolverineRedisPeer,
}

impl WolverinePublisher {
    /// Binds an explicit wire codec to the ordinary Redis publisher.
    pub fn new(broker: Broker, codec: WolverineRedisCodec) -> Self {
        Self {
            broker,
            peer: WolverineRedisPeer::new(codec, None),
        }
    }
}

impl Transport for WolverinePublisher {
    async fn publish(&self, destination: &str, envelope: &Envelope) -> Result<(), TransportError> {
        // A one-way stream entry cannot complete a native reply waiter.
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
        self.peer
            .send(
                &self.broker,
                destination,
                envelope,
                &WolverineMetadata::default(),
            )
            .await
            .map(|_| ())
            .map_err(|error| match error {
                Error::Invalid(_) | Error::Unsupported => TransportError::Rejected,
                _ => TransportError::Transient,
            })
    }
}

/// Bidirectional Redis Streams peer harness entrypoint matching
/// `Phase2.Brokers.Core --profile redis-streams`.
pub struct WolverineRedisPeer {
    codec: WolverineRedisCodec,
    identity_scope: Option<WolverineRedisIdentityScope>,
}

impl WolverineRedisPeer {
    /// Creates a peer harness around `codec` and optional durable UUIDv5 scope.
    pub fn new(
        codec: WolverineRedisCodec,
        identity_scope: Option<WolverineRedisIdentityScope>,
    ) -> Self {
        Self {
            codec,
            identity_scope,
        }
    }

    /// Borrows the underlying Redis Wolverine codec.
    pub fn codec(&self) -> &WolverineRedisCodec {
        &self.codec
    }

    /// Encodes and appends one Wolverine stream entry (`"payload"` + `"wolverine-*"`)
    /// to a configured route alias.
    pub async fn send(
        &self,
        broker: &Broker,
        alias: &str,
        envelope: &Envelope,
        meta: &WolverineMetadata,
    ) -> Result<Receipt, Error> {
        let entry = self
            .codec
            .encode(envelope, meta)
            .map_err(|_| Error::Invalid("wolverine encode"))?;
        let slices = entry.as_slices();
        broker
            .send_wolverine_fields(alias, entry.body_field, &slices)
            .await
    }

    /// Receives a page of entries and decodes each without settling them.
    pub async fn receive_batch(
        &self,
        receiver: &mut Receiver,
        count: usize,
        wait: Duration,
        reclaim_after: Duration,
    ) -> Result<Vec<Result<(HeldMessage, WolverineDecoded), (HeldMessage, WolverineError)>>, Error>
    {
        let entries = receiver.receive(count, wait, reclaim_after).await?;
        let mut results = Vec::with_capacity(entries.len());
        for held in entries {
            match self
                .codec
                .decode_held(&held, self.identity_scope.as_ref(), None)
            {
                Ok(decoded) => results.push(Ok((held, decoded))),
                Err(err) => results.push(Err((held, err))),
            }
        }
        Ok(results)
    }

    /// Validates `request_meta.reply_uri` on `expected_db`, encodes a Wolverine
    /// response, and appends it to the allowlisted reply stream.
    pub async fn send_allowlisted_reply(
        &self,
        broker: &Broker,
        expected_db: i32,
        request_meta: &WolverineMetadata,
        request_id: Uuid,
        reply_envelope: &Envelope,
    ) -> Result<Receipt, Error> {
        let stream = self
            .codec
            .validate_reply_stream(request_meta, expected_db)
            .map_err(|_| Error::Invalid("unallowlisted reply stream"))?;
        let owner = if self
            .codec
            .binding
            .reply_allowlist()
            .is_temporary_redis(expected_db, &stream)
        {
            Some(temporary::reply_owner(
                broker,
                expected_db,
                request_meta,
                request_id,
            )?)
        } else {
            None
        };
        let reply_meta = WolverineMetadata::for_response(
            request_meta,
            request_id,
            reply_envelope.id(),
            reply_envelope.created_at(),
        );
        let entry = self
            .codec
            .encode_fields(reply_envelope, reply_meta)
            .map_err(|_| Error::Invalid("wolverine reply encode"))?;
        let slices = entry.as_slices();
        broker
            .send_wolverine_stream_fields(&stream, entry.body_field, &slices, owner.as_deref())
            .await
    }

    /// Schedules one binary `EnvelopeSerializer` single frame into `{stream}:scheduled`.
    pub async fn schedule_binary(
        &self,
        broker: &Broker,
        alias: &str,
        envelope: &Envelope,
        meta: &WolverineMetadata,
        due_at: DateTime<Utc>,
    ) -> Result<(), Error> {
        let bytes = self
            .codec
            .encode_scheduled_binary(envelope, meta)
            .map_err(|_| Error::Invalid("wolverine binary schedule encode"))?;
        broker
            .schedule_wolverine_zset(alias, due_at.timestamp_millis(), &bytes)
            .await
    }

    /// Dead-letters an unsettled delivery into `dlq_alias` using Wolverine's
    /// binary `"envelope"` DLQ shape (`MoveToErrorsAsync`) and settles original.
    pub async fn dead_letter_binary(
        &self,
        held: &mut HeldMessage,
        dlq_alias: &str,
        envelope: &Envelope,
        meta: &WolverineMetadata,
        database_id: i32,
        failure: WolverineRedisFailure<'_>,
    ) -> Result<String, Error> {
        let entry = self
            .codec
            .encode_dlq_binary_entry(envelope, meta, database_id, held.stream(), failure)
            .map_err(|_| Error::Invalid("wolverine binary dlq encode"))?;
        let slices = entry.as_slices();
        held.dead_letter_wolverine(dlq_alias, entry.body_field, &slices)
            .await
    }
}

fn validate_failure(
    source_stream: &str,
    failure: WolverineRedisFailure<'_>,
) -> Result<(), WolverineError> {
    if source_stream.is_empty()
        || source_stream.contains('/')
        || failure.attempts == 0
        || failure.exception_type.is_empty()
        || failure.exception_type.len() > 1024
        || failure.message.len() > 8192
    {
        return Err(WolverineError::Malformed);
    }
    Ok(())
}
