//! Offline unit tests for the opt-in RabbitMQ Wolverine V6.62.0 wire adapter.
#![cfg(feature = "wolverine-interop")]

use std::sync::Arc;

use chrono::{DateTime, Duration, Utc};
use lapin::BasicProperties;
use lapin::types::{AMQPValue, FieldArray, FieldTable, LongString, ShortString};
use raddle::wire::{Envelope, WireMessage};
use raddle_rabbitmq::DeadLetterFailure;
use raddle_rabbitmq::wolverine::WolverineRabbitMqCodec;
use raddle_serialization::wolverine::metadata::{PROTOCOL_VERSION_KEY, PROTOCOL_VERSION_VALUE};
use raddle_serialization::wolverine::uri::ReplyUriPrefix;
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

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct ReadingReceipt {
    sensor: String,
    sequence: u32,
    accepted: bool,
}

impl WireMessage for ReadingReceipt {
    const NAME: &'static str = "interop.reading-receipt";
    const VERSION: u32 = 1;
}

fn sample_utc() -> Result<DateTime<Utc>, Box<dyn std::error::Error>> {
    DateTime::from_timestamp(1_796_826_605, 123_456_000).ok_or_else(|| "invalid timestamp".into())
}

fn sample_codec() -> Result<WolverineRabbitMqCodec, Box<dyn std::error::Error>> {
    let mut registry = Registry::default();
    registry.json::<PutReading>()?;
    registry.json::<ReadingReceipt>()?;
    let codecs = Arc::new(EndpointCodecs::new(Arc::new(registry), Limits::default())?);
    let mut aliases = WolverineAliasRegistry::default();
    aliases.register_identity::<PutReading>("interop.put-reading", 1)?;
    aliases.register_identity::<ReadingReceipt>("interop.reading-receipt", 1)?;
    let mut allowlist = ReplyUriAllowlist::new();
    allowlist.allow_prefix(ReplyUriPrefix::RabbitMqQueue {
        prefix: "wolverine.response.".into(),
    })?;
    let binding = Arc::new(WolverineEndpointBinding::new(
        Arc::new(aliases),
        codecs,
        WolverineLimits::default(),
        Arc::new(allowlist),
    )?);
    Ok(WolverineRabbitMqCodec::new(binding))
}

#[test]
fn rabbit_five_native_props_and_fifteen_headers_round_trip_without_void_or_reply_to()
-> Result<(), Box<dyn std::error::Error>> {
    let codec = sample_codec()?;
    let now = sample_utc()?;
    let id = Uuid::parse_str("11111111-2222-4333-8444-555555555555")?;
    let conv_id = Uuid::parse_str("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee")?;
    let msg = PutReading {
        sensor: "sensor-7".into(),
        sequence: 42,
        note: Some("München 🌐".into()),
    };
    let envelope = Envelope::with_identity(id, now, &msg)?;
    let meta = WolverineMetadata {
        correlation_id: Some("corr/rabbit-42".into()),
        conversation_id: Some(conv_id),
        reply_uri: Some("rabbitmq://queue/wolverine.response.node-1".into()),
        reply_requested: Some("interop.reading-receipt.V1".into()),
        deduplication_id: Some("dedup-rabbit-7".into()),
        deliver_by: Some(now + Duration::seconds(30)),
        tenant_id: Some("tenant-b".into()),
        ..WolverineMetadata::default()
    };

    let frame = codec.encode(&envelope, &meta, now)?;
    assert_eq!(frame.properties.delivery_mode(), &Some(2));
    assert_eq!(
        frame
            .properties
            .message_id()
            .as_ref()
            .map(ShortString::as_str),
        Some("11111111-2222-4333-8444-555555555555")
    );
    assert_eq!(
        frame.properties.kind().as_ref().map(ShortString::as_str),
        Some("interop.put-reading.V1")
    );
    assert_eq!(
        frame
            .properties
            .content_type()
            .as_ref()
            .map(ShortString::as_str),
        Some("application/json")
    );
    assert_eq!(
        frame
            .properties
            .correlation_id()
            .as_ref()
            .map(ShortString::as_str),
        Some("corr/rabbit-42")
    );
    assert_eq!(
        frame
            .properties
            .expiration()
            .as_ref()
            .map(ShortString::as_str),
        Some("30000")
    );
    assert!(frame.properties.reply_to().is_none());

    let headers = frame
        .properties
        .headers()
        .as_ref()
        .ok_or("missing AMQP headers")?;
    // The 5 native properties are never duplicated inside AMQP Headers.
    for native_key in [
        "id",
        "correlation-id",
        "message-type",
        "content-type",
        "deliver-by",
    ] {
        assert!(!headers.inner().contains_key(&ShortString::from(native_key)));
    }
    // Every emitted value is LongString, never AMQPValue::Void.
    assert!(
        headers
            .inner()
            .values()
            .all(|v| matches!(v, AMQPValue::LongString(_)))
    );
    assert!(
        headers
            .inner()
            .contains_key(&ShortString::from(PROTOCOL_VERSION_KEY))
    );

    let decoded = codec.decode(&frame.body, &frame.properties, None, None)?;
    let WolverineDecoded::Message(received) = decoded else {
        return Err("expected Message disposition".into());
    };
    assert_eq!(received.envelope.id(), id);
    assert_eq!(received.envelope.decode::<PutReading>()?, msg);
    assert_eq!(
        received.metadata.correlation_id.as_deref(),
        Some("corr/rabbit-42")
    );
    assert_eq!(received.metadata.conversation_id, Some(conv_id));
    assert_eq!(
        received.metadata.deduplication_id.as_deref(),
        Some("dedup-rabbit-7")
    );
    assert!(
        !received
            .metadata
            .foreign_headers
            .contains_key(PROTOCOL_VERSION_KEY)
    );
    assert_eq!(
        codec.validate_reply_queue(&received.metadata)?,
        "wolverine.response.node-1"
    );
    Ok(())
}

#[test]
fn rabbit_rejects_expired_or_overflowing_deliver_by_and_unallowlisted_reply()
-> Result<(), Box<dyn std::error::Error>> {
    let codec = sample_codec()?;
    let now = sample_utc()?;
    let id = Uuid::parse_str("22222222-2222-4333-8444-555555555555")?;
    let envelope = Envelope::with_identity(
        id,
        now,
        &PutReading {
            sensor: "sensor-7".into(),
            sequence: 1,
            note: None,
        },
    )?;

    let expired = WolverineMetadata {
        deliver_by: Some(now - Duration::seconds(1)),
        ..WolverineMetadata::default()
    };
    assert_eq!(
        codec.encode(&envelope, &expired, now).err(),
        Some(WolverineError::Projection)
    );

    let overflow = WolverineMetadata {
        deliver_by: Some(now + Duration::days(30)),
        ..WolverineMetadata::default()
    };
    assert_eq!(
        codec.encode(&envelope, &overflow, now).err(),
        Some(WolverineError::Projection)
    );

    let bad_reply = WolverineMetadata {
        reply_uri: Some("rabbitmq://queue/attacker.stolen".into()),
        ..WolverineMetadata::default()
    };
    assert_eq!(
        codec.validate_reply_queue(&bad_reply),
        Err(WolverineError::UnallowlistedReplyUri)
    );
    Ok(())
}

#[test]
fn rabbit_interop_friendly_dlq_preserves_type_and_stamps_flat_headers_and_parses_x_death()
-> Result<(), Box<dyn std::error::Error>> {
    let codec = sample_codec()?;
    let now = sample_utc()?;
    let id = Uuid::parse_str("33333333-2222-4333-8444-555555555555")?;
    let envelope = Envelope::with_identity(
        id,
        now,
        &PutReading {
            sensor: "sensor-7".into(),
            sequence: 42,
            note: Some("München 🌐".into()),
        },
    )?;
    let frame = codec.encode(
        &envelope,
        &WolverineMetadata {
            correlation_id: Some("corr-dlq".into()),
            reply_uri: Some("rabbitmq://queue/wolverine.response.a".into()),
            ..WolverineMetadata::default()
        },
        now,
    )?;

    let dlq = codec.encode_dead_letter(
        &frame.body,
        &frame.properties,
        "orders.in",
        DeadLetterFailure {
            exception_type: "System.InvalidOperationException",
            message: "INTEROP-FAIL-42",
            stack: "line1\nline2",
            failed_at_ms: 1_796_826_605_123,
            attempts: 3,
        },
    )?;

    assert_eq!(
        dlq.properties.kind().as_ref().map(ShortString::as_str),
        Some("interop.put-reading.V1")
    );
    assert!(dlq.properties.expiration().is_none());

    let decoded = codec.decode(&dlq.body, &dlq.properties, None, None)?;
    let WolverineDecoded::Message(msg) = decoded else {
        return Err("expected decoded DLQ message".into());
    };
    let dlq_meta = msg.metadata.dlq.as_ref().ok_or("missing dlq metadata")?;
    assert_eq!(
        dlq_meta.exception_type.as_deref(),
        Some("System.InvalidOperationException")
    );
    assert_eq!(
        dlq_meta.original_destination.as_deref(),
        Some("rabbitmq://queue/orders.in")
    );
    assert_eq!(msg.metadata.attempts, 3);
    assert!(msg.metadata.reply_uri.is_none());

    // Also verify Void header skipping and x-death[0] extraction.
    let mut table = FieldTable::default();
    table.insert("ignored-void".into(), AMQPValue::Void);
    table.insert(
        PROTOCOL_VERSION_KEY.into(),
        AMQPValue::LongString(LongString::from(PROTOCOL_VERSION_VALUE)),
    );
    table.insert(
        "sent-at".into(),
        AMQPValue::LongString(LongString::from("2026-12-09 14:30:05:123456 Z")),
    );
    let mut death = FieldTable::default();
    death.insert("queue".into(), AMQPValue::LongString("orders.in".into()));
    death.insert("reason".into(), AMQPValue::LongString("rejected".into()));
    death.insert("count".into(), AMQPValue::LongLongInt(2));
    table.insert(
        "x-death".into(),
        AMQPValue::FieldArray(FieldArray::from(vec![AMQPValue::FieldTable(death)])),
    );
    let props = BasicProperties::default()
        .with_message_id(id.to_string().into())
        .with_type("interop.put-reading.V1".into())
        .with_content_type("application/json".into())
        .with_headers(table);
    let parsed_death =
        WolverineRabbitMqCodec::parse_x_death(&props).ok_or("missing parsed x-death")?;
    assert_eq!(parsed_death.queue.as_deref(), Some("orders.in"));
    assert_eq!(parsed_death.reason.as_deref(), Some("rejected"));
    assert_eq!(parsed_death.count, Some(2));
    assert!(matches!(
        codec.decode(&frame.body, &props, None, None)?,
        WolverineDecoded::Message(_)
    ));
    Ok(())
}

#[test]
fn normalize_wolverine_amqp_uri_maps_trailing_slash_to_default_vhost() {
    use raddle_rabbitmq::wolverine::normalize_wolverine_amqp_uri;

    assert_eq!(
        normalize_wolverine_amqp_uri("amqp://phase2:phase2_local@127.0.0.1:5672/"),
        "amqp://phase2:phase2_local@127.0.0.1:5672/%2f"
    );
    assert_eq!(
        normalize_wolverine_amqp_uri("amqps://u:p@127.0.0.1:5671/"),
        "amqps://u:p@127.0.0.1:5671/%2f"
    );
    assert_eq!(
        normalize_wolverine_amqp_uri("amqp://phase2:phase2_local@127.0.0.1:5672/%2f"),
        "amqp://phase2:phase2_local@127.0.0.1:5672/%2f"
    );
    assert_eq!(
        normalize_wolverine_amqp_uri("amqp://phase2:phase2_local@127.0.0.1:5672/custom"),
        "amqp://phase2:phase2_local@127.0.0.1:5672/custom"
    );
    assert_eq!(
        normalize_wolverine_amqp_uri("amqp://phase2:phase2_local@127.0.0.1:5672"),
        "amqp://phase2:phase2_local@127.0.0.1:5672"
    );
}
