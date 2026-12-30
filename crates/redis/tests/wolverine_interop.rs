//! Wire fixtures and opt-in real Redis invocation tests.
#![cfg(feature = "wolverine-interop")]

#[path = "wolverine_interop/temporary.rs"]
mod temporary;

use std::sync::Arc;

use chrono::{DateTime, Utc};
use raddle::wire::{Envelope, WireMessage};
use raddle_redis::wolverine::{
    BINARY_ENVELOPE_FIELD, BODY_FIELD, PROTOCOL_VERSION_FIELD, REDIS_ENTRY_ID_HEADER,
    WolverineRedisCodec, WolverineRedisFailure, WolverineRedisIdentityScope,
};
use raddle_serialization::wolverine::identity::redis_stream_entry_identity;
use raddle_serialization::wolverine::metadata::PROTOCOL_VERSION_VALUE;
use raddle_serialization::wolverine::uri::WolverineEndpointUri;
use raddle_serialization::wolverine::{
    ReplyUriAllowlist, WolverineAliasRegistry, WolverineDecoded, WolverineEndpointBinding,
    WolverineError, WolverineLimits, WolverineMetadata,
};
use raddle_serialization::{EndpointCodecs, Limits, Registry};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct PutReading {
    sensor: String,
    sequence: u32,
    note: Option<String>,
}

impl WireMessage for PutReading {
    const NAME: &'static str = "interop.put-reading";
    const VERSION: u32 = 1;
}

fn sample_utc() -> Result<DateTime<Utc>, Box<dyn std::error::Error>> {
    DateTime::from_timestamp(1_796_826_605, 123_456_000).ok_or_else(|| "invalid timestamp".into())
}

fn sample_codec() -> Result<WolverineRedisCodec, Box<dyn std::error::Error>> {
    let mut allowlist = ReplyUriAllowlist::new();
    allowlist.allow_exact(WolverineEndpointUri::RedisStream {
        db: 0,
        stream_key: "wolverine-response-1".into(),
    })?;
    codec_with(allowlist)
}

fn codec_with(
    allowlist: ReplyUriAllowlist,
) -> Result<WolverineRedisCodec, Box<dyn std::error::Error>> {
    let mut registry = Registry::default();
    registry.json::<PutReading>()?;
    let codecs = Arc::new(EndpointCodecs::new(Arc::new(registry), Limits::default())?);
    let mut aliases = WolverineAliasRegistry::default();
    aliases.register_identity::<PutReading>("interop.put-reading", 1)?;
    let binding = Arc::new(WolverineEndpointBinding::new(
        Arc::new(aliases),
        codecs,
        WolverineLimits::default(),
        Arc::new(allowlist),
    )?);
    Ok(WolverineRedisCodec::new(binding))
}

#[test]
fn ordinary_stream_correlation_and_parent_fall_back_independently()
-> Result<(), Box<dyn std::error::Error>> {
    let codec = sample_codec()?;
    let plain = Envelope::encode(&PutReading {
        sensor: "meter".into(),
        sequence: 1,
        note: None,
    })?
    .with_header("correlation-id".into(), "untrusted".into())?
    .with_header("parent-id".into(), "untrusted".into())?;
    let correlation = Uuid::new_v4();
    let parent = Uuid::new_v4();
    let native = plain.clone().correlated(correlation, parent)?;
    let fields = |env: &Envelope, correlation_id, parent_id| -> Result<_, WolverineError> {
        let entry = codec.encode(
            env,
            &WolverineMetadata {
                correlation_id,
                parent_id,
                ..Default::default()
            },
        )?;
        let get = |name| {
            entry
                .fields
                .iter()
                .find(|(key, _)| key == name)
                .map(|(_, bytes)| bytes.clone())
        };
        Ok((get("wolverine-correlation-id"), get("wolverine-parent-id")))
    };
    let c = Some(correlation.to_string().into_bytes());
    let p = Some(parent.to_string().into_bytes());
    assert_eq!(fields(&plain, None, None)?, (None, None));
    assert_eq!(fields(&native, None, None)?, (c.clone(), p.clone()));
    assert_eq!(
        fields(&native, Some("trace".into()), None)?,
        (Some(b"trace".to_vec()), p)
    );
    assert_eq!(
        fields(&native, None, Some("root".into()))?,
        (c, Some(b"root".to_vec()))
    );
    Ok(())
}

#[test]
fn redis_payload_double_prefixed_protocol_version_and_entry_id_isolation()
-> Result<(), Box<dyn std::error::Error>> {
    let codec = sample_codec()?;
    let now = sample_utc()?;
    let id = Uuid::parse_str("11111111-2222-4333-8444-555555555555")?;
    let msg = PutReading {
        sensor: "sensor-7".into(),
        sequence: 42,
        note: Some("München 🌐".into()),
    };
    let envelope = Envelope::with_identity(id, now, &msg)?;
    let mut meta = WolverineMetadata {
        correlation_id: Some("corr-redis-7".into()),
        reply_uri: Some("redis://stream/0/wolverine-response-1".into()),
        ..WolverineMetadata::default()
    };
    // Old redis-entry-id must be suppressed on outgoing sends.
    meta.foreign_headers
        .insert(REDIS_ENTRY_ID_HEADER.into(), "1700000000000-9".into());

    let entry = codec.encode(&envelope, &meta)?;
    assert_eq!(entry.body_field, BODY_FIELD);
    assert!(entry.fields.iter().any(|(k, _)| k == BODY_FIELD));
    assert!(!entry.fields.iter().any(|(k, _)| k == "body"));
    assert!(
        entry
            .fields
            .iter()
            .any(|(k, v)| k == PROTOCOL_VERSION_FIELD && v == PROTOCOL_VERSION_VALUE.as_bytes())
    );
    assert!(
        !entry
            .fields
            .iter()
            .any(|(k, _)| k == "wolverine-redis-entry-id")
    );

    // Inject spoofed wolverine-redis-entry-id and unrelated non-wolverine field on receive.
    let mut slices = entry.as_slices();
    slices.push(("wolverine-redis-entry-id", b"9999-0"));
    slices.push(("unrelated-field", b"ignored"));

    let decoded = codec.decode_fields("interop-in", "1796826605123-0", &slices, None, None)?;
    let WolverineDecoded::Message(received) = decoded else {
        return Err("expected Message disposition".into());
    };
    assert_eq!(received.envelope.id(), id);
    assert_eq!(received.envelope.decode::<PutReading>()?, msg);
    assert_eq!(
        received
            .metadata
            .foreign_headers
            .get(REDIS_ENTRY_ID_HEADER)
            .map(String::as_str),
        Some("1796826605123-0")
    );
    assert!(
        !received
            .metadata
            .foreign_headers
            .contains_key("wolverine-protocol-version")
    );
    assert_eq!(
        codec.validate_reply_stream(&received.metadata, 0)?,
        "wolverine-response-1"
    );
    assert_eq!(
        codec.validate_reply_stream(&received.metadata, 1),
        Err(WolverineError::UnallowlistedReplyUri)
    );
    Ok(())
}

#[test]
fn redis_rejects_body_only_entry_and_derives_uuidv5_on_absent_id()
-> Result<(), Box<dyn std::error::Error>> {
    let codec = sample_codec()?;
    let now = sample_utc()?;
    let body = serde_json::to_vec(&PutReading {
        sensor: "sensor-7".into(),
        sequence: 3,
        note: None,
    })?;

    // Native Raddle "body" field without "payload" is rejected.
    assert_eq!(
        codec
            .decode_fields("interop-in", "1-0", &[("body", &body)], None, Some(now))
            .err(),
        Some(WolverineError::Malformed)
    );

    // Missing wolverine-id derives exact RedisStreamEntryIdentity UUIDv5.
    let scope = WolverineRedisIdentityScope {
        broker: "redis".into(),
        tenant_id: Some("tenant-a".into()),
        database_id: 2,
        consumer_group: "group-a".into(),
    };
    let decoded = codec.decode_fields(
        "orders",
        "1796826605123-7",
        &[
            (BODY_FIELD, &body),
            ("wolverine-message-type", b"interop.put-reading.V1"),
            ("wolverine-sent-at", b"2026-12-09 14:30:05:123456 Z"),
            (PROTOCOL_VERSION_FIELD, b"1.0"),
        ],
        Some(&scope),
        None,
    )?;
    let WolverineDecoded::Message(msg) = decoded else {
        return Err("expected Message disposition".into());
    };
    let expected = redis_stream_entry_identity(
        "redis",
        Some("tenant-a"),
        2,
        "group-a",
        "orders",
        "1796826605123-7",
    );
    assert_eq!(msg.envelope.id(), expected);
    Ok(())
}

#[test]
fn redis_scheduled_binary_and_dlq_dual_shapes_round_trip() -> Result<(), Box<dyn std::error::Error>>
{
    let codec = sample_codec()?;
    let now = sample_utc()?;
    let id = Uuid::parse_str("33333333-2222-4333-8444-555555555555")?;
    let payload = PutReading {
        sensor: "sensor-7".into(),
        sequence: 99,
        note: Some("München 🌐".into()),
    };
    let envelope = Envelope::with_identity(id, now, &payload)?;
    let meta = WolverineMetadata {
        correlation_id: Some("corr-sched".into()),
        time_to_send: Some(now),
        ..WolverineMetadata::default()
    };

    // Scheduled binary sorted-set frame round-trips.
    let sched_bytes = codec.encode_scheduled_binary(&envelope, &meta)?;
    let WolverineDecoded::Message(sched_decoded) = codec.decode_scheduled_binary(&sched_bytes)?
    else {
        return Err("expected decoded scheduled binary message".into());
    };
    assert_eq!(sched_decoded.envelope.id(), id);
    assert_eq!(sched_decoded.envelope.decode::<PutReading>()?, payload);

    // MoveToErrorsAsync binary DLQ shape round-trips.
    let failure = WolverineRedisFailure {
        exception_type: "System.InvalidOperationException",
        message: "INTEROP-FAIL-42",
        stack: "stack-line-1\nstack-line-2",
        failed_at_ms: 1_796_826_605_123,
        attempts: 4,
    };
    let bin_dlq = codec.encode_dlq_binary_entry(&envelope, &meta, 0, "orders", failure)?;
    assert_eq!(bin_dlq.body_field, BINARY_ENVELOPE_FIELD);
    let bin_slices = bin_dlq.as_slices();
    let (decoded_bin, dlq_headers) = codec.decode_dlq_binary_entry(&bin_slices)?;
    assert!(matches!(decoded_bin, WolverineDecoded::Message(_)));
    assert_eq!(
        dlq_headers.original_destination.as_deref(),
        Some("redis://stream/0/orders")
    );
    assert_eq!(
        dlq_headers.exception_type.as_deref(),
        Some("System.InvalidOperationException")
    );

    // TryBuildDeadLetterSender stream-field DLQ shape round-trips.
    let stream_dlq = codec.encode_dlq_stream_entry(&envelope, &meta, 0, "orders", failure)?;
    let stream_slices = stream_dlq.as_slices();
    let WolverineDecoded::Message(stream_msg) =
        codec.decode_fields("orders:dead-letter", "2-0", &stream_slices, None, None)?
    else {
        return Err("expected decoded stream DLQ message".into());
    };
    assert_eq!(
        stream_msg
            .metadata
            .dlq
            .as_ref()
            .and_then(|d| d.original_destination.as_deref()),
        Some("redis://stream/0/orders")
    );
    Ok(())
}
