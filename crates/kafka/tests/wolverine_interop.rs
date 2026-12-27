//! Offline unit tests for the opt-in Kafka Wolverine V6.62.0 wire adapter.
#![cfg(feature = "wolverine-interop")]

use std::sync::Arc;

use chrono::{DateTime, Utc};
use raddle::grouping::{Dispatch, GroupId};
use raddle::wire::{Envelope, WireMessage};
use raddle_kafka::wolverine::{
    INTEROP_MAX_HEADERS, WolverineKafkaCodec, WolverineKafkaIdentityScope, interop_limits,
};
use raddle_kafka::{Failure, Header};
use raddle_serialization::wolverine::identity::kafka_record_identity;
use raddle_serialization::wolverine::metadata::{PROTOCOL_VERSION_KEY, PROTOCOL_VERSION_VALUE};
use raddle_serialization::wolverine::uri::ReplyUriPrefix;
use raddle_serialization::wolverine::{
    ReplyUriAllowlist, WolverineAliasRegistry, WolverineControlKind, WolverineDecoded,
    WolverineEndpointBinding, WolverineError, WolverineLimits, WolverineMetadata,
};
use raddle_serialization::{EndpointCodecs, Limits, Registry};
use rdkafka::Timestamp;
use rdkafka::message::{Header as NativeHeader, OwnedHeaders, OwnedMessage};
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

fn sample_codec() -> Result<WolverineKafkaCodec, Box<dyn std::error::Error>> {
    let mut registry = Registry::default();
    registry.json::<PutReading>()?;
    let codecs = Arc::new(EndpointCodecs::new(Arc::new(registry), Limits::default())?);
    let mut aliases = WolverineAliasRegistry::default();
    aliases.register_identity::<PutReading>("interop.put-reading", 1)?;
    let mut allowlist = ReplyUriAllowlist::new();
    allowlist.allow_prefix(ReplyUriPrefix::KafkaTopic {
        protocol: "kafka".into(),
        prefix: "wolverine.response.".into(),
    })?;
    let binding = Arc::new(WolverineEndpointBinding::new(
        Arc::new(aliases),
        codecs,
        WolverineLimits::default(),
        Arc::new(allowlist),
    )?);
    Ok(WolverineKafkaCodec::new(binding))
}

#[test]
fn kafka_keyed_record_round_trip_and_non_null_header_order()
-> Result<(), Box<dyn std::error::Error>> {
    assert_eq!(interop_limits().max_headers, INTEROP_MAX_HEADERS);
    let codec = sample_codec()?;
    let now = sample_utc()?;
    let id = Uuid::parse_str("11111111-2222-4333-8444-555555555555")?;
    let msg = PutReading {
        sensor: "sensor-7".into(),
        sequence: 42,
        note: Some("München 🌐".into()),
    };
    let envelope = Envelope::with_identity(id, now, &msg)?.with_dispatch(Dispatch::resolved(
        Some(GroupId::new("grp-1")),
        Some("pk-sensor-7".into()),
    ))?;
    let mut meta = WolverineMetadata {
        correlation_id: Some("corr-kafka-7".into()),
        reply_uri: Some("kafka://topic/wolverine.response.node-1".into()),
        deduplication_id: Some("dedup-k7".into()),
        ..WolverineMetadata::default()
    };
    meta.foreign_headers
        .insert("x-trace".into(), "custom-1".into());

    let record = codec.encode(&envelope, &meta, None)?;
    assert_eq!(record.key.as_deref(), Some(b"pk-sensor-7".as_slice()));
    assert!(record.value.is_some());
    assert!(record.headers.iter().all(|h| h.value().is_some()));
    let last_header = record.headers.last().ok_or("missing trailing header")?;
    assert_eq!(last_header.name(), PROTOCOL_VERSION_KEY);
    assert_eq!(last_header.value(), Some(PROTOCOL_VERSION_VALUE.as_bytes()));

    let raw_headers: Vec<(&str, Option<&[u8]>)> = record
        .headers
        .iter()
        .map(|h: &Header| (h.name(), h.value()))
        .collect();
    let delivery = codec.decode_parts(
        "interop.in",
        2,
        19,
        record.key.as_deref(),
        record.value.as_deref(),
        &raw_headers,
        None,
        None,
    )?;
    assert_eq!(delivery.coordinates.topic, "interop.in");
    assert_eq!(delivery.coordinates.partition, 2);
    assert_eq!(delivery.coordinates.offset, 19);
    assert_eq!(delivery.key.as_deref(), Some("pk-sensor-7"));
    let WolverineDecoded::Message(decoded) = delivery.decoded else {
        return Err("expected Message disposition".into());
    };
    assert_eq!(decoded.envelope.id(), id);
    assert_eq!(decoded.envelope.decode::<PutReading>()?, msg);
    assert_eq!(
        codec.validate_reply_topic(&decoded.metadata)?,
        "wolverine.response.node-1"
    );
    Ok(())
}

#[test]
fn kafka_correlation_falls_back_per_field_only_to_typed_ids()
-> Result<(), Box<dyn std::error::Error>> {
    let codec = sample_codec()?;
    let plain = Envelope::encode(&PutReading {
        sensor: "ordinary".into(),
        sequence: 42,
        note: None,
    })?
    .with_header("correlation-id".into(), "loose".into())?
    .with_header("parent-id".into(), "loose".into())?;
    let correlation = Uuid::new_v4();
    let cause = Uuid::new_v4();
    let typed = plain.clone().correlated(correlation, cause)?;
    let native = correlation.to_string();
    let parent = cause.to_string();
    for (envelope, corr, causation, expected_corr, expected_parent) in [
        (&plain, None, None, None, None),
        (
            &typed,
            None,
            None,
            Some(native.as_str()),
            Some(parent.as_str()),
        ),
        (
            &typed,
            Some("explicit"),
            None,
            Some("explicit"),
            Some(parent.as_str()),
        ),
        (
            &typed,
            None,
            Some("trace"),
            Some(native.as_str()),
            Some("trace"),
        ),
    ] {
        let meta = WolverineMetadata {
            correlation_id: corr.map(str::to_owned),
            parent_id: causation.map(str::to_owned),
            ..Default::default()
        };
        let record = codec.encode(envelope, &meta, None)?;
        for (name, expected) in [
            ("correlation-id", expected_corr),
            ("parent-id", expected_parent),
        ] {
            let mut values = record.headers.iter().filter(|h| h.name() == name);
            assert_eq!(
                values.next().map(Header::value),
                expected.map(|s| Some(s.as_bytes()))
            );
            assert!(values.next().is_none());
        }
    }
    Ok(())
}

#[test]
fn ordinary_application_requires_the_senders_original_id() -> Result<(), Box<dyn std::error::Error>>
{
    let codec = sample_codec()?;
    let body = serde_json::to_vec(&PutReading {
        sensor: "clr-original".into(),
        sequence: 41,
        note: Some("München λ".into()),
    })?;
    let delivery = codec.decode_parts(
        "app.in",
        0,
        0,
        None,
        Some(&body),
        &[("message-type", Some(b"interop.put-reading.V1"))],
        Some(sample_utc()?),
        None,
    );
    assert!(matches!(delivery, Err(WolverineError::Malformed)));
    Ok(())
}

#[test]
fn kafka_last_wins_null_reserved_rejection_tombstone_ping_and_uuidv5_identity()
-> Result<(), Box<dyn std::error::Error>> {
    let codec = sample_codec()?;
    let now = sample_utc()?;
    let body = serde_json::to_vec(&PutReading {
        sensor: "sensor-7".into(),
        sequence: 7,
        note: None,
    })?;
    let scope = WolverineKafkaIdentityScope {
        broker: "kafka".into(),
        tenant_id: Some("tenant-a".into()),
        group_id: "interop-group".into(),
    };

    // Null value on reserved header is refused.
    let err = codec
        .decode_parts(
            "orders",
            0,
            5,
            Some(b"k1"),
            Some(&body),
            &[
                ("message-type", Some(b"interop.put-reading.V1")),
                ("correlation-id", None),
                ("sent-at", Some(b"2026-12-09 14:30:05:123456 Z")),
            ],
            Some(now),
            Some(&scope),
        )
        .err();
    assert_eq!(err, Some(WolverineError::Malformed));

    // Non-UTF-8 key is refused on the Wolverine interop profile.
    let bad_key = codec
        .decode_parts(
            "orders",
            0,
            5,
            Some(&[0xff, 0xfe]),
            Some(&body),
            &[],
            Some(now),
            Some(&scope),
        )
        .err();
    assert_eq!(bad_key, Some(WolverineError::Malformed));

    // Duplicate headers resolve last-wins, non-reserved null ignored, absent id derives UUIDv5.
    let delivery = codec.decode_parts(
        "orders",
        3,
        41,
        Some(b"k1"),
        Some(&body),
        &[
            ("message-type", Some(b"unknown.V9")),
            ("message-type", Some(b"interop.put-reading.V1")),
            ("x-optional", None),
            ("sent-at", Some(b"2026-12-09 14:30:05:123456 Z")),
            (
                PROTOCOL_VERSION_KEY,
                Some(PROTOCOL_VERSION_VALUE.as_bytes()),
            ),
        ],
        Some(now),
        Some(&scope),
    )?;
    let WolverineDecoded::Message(decoded) = delivery.decoded else {
        return Err("expected Message disposition".into());
    };
    let expected_uuid =
        kafka_record_identity("kafka", Some("tenant-a"), "interop-group", "orders", 3, 41);
    assert_eq!(decoded.envelope.id(), expected_uuid);

    // Tombstone decodes as KafkaTombstone control without WireError.
    let tomb = codec.encode_tombstone("compacted-key", &[("x-reason".into(), "delete".into())])?;
    assert!(tomb.value.is_none());
    let tomb_headers: Vec<(&str, Option<&[u8]>)> =
        tomb.headers.iter().map(|h| (h.name(), h.value())).collect();
    let tomb_delivery = codec.decode_parts(
        "orders",
        1,
        10,
        tomb.key.as_deref(),
        None,
        &tomb_headers,
        None,
        None,
    )?;
    assert!(matches!(
        tomb_delivery.decoded,
        WolverineDecoded::Control {
            kind: WolverineControlKind::KafkaTombstone,
            ..
        }
    ));

    // Liveness ping record decodes as Ping.
    let ping = codec.decode_parts(
        "orders",
        0,
        0,
        Some(b"ping"),
        Some(b"ping"),
        &[],
        None,
        None,
    )?;
    assert!(matches!(
        ping.decoded,
        WolverineDecoded::Control {
            kind: WolverineControlKind::Ping,
            ..
        }
    ));
    Ok(())
}

#[test]
fn kafka_dlq_record_formats_kafka_topic_uri() -> Result<(), Box<dyn std::error::Error>> {
    let codec = sample_codec()?;
    let now = sample_utc()?;
    let headers = OwnedHeaders::new()
        .insert(NativeHeader {
            key: "message-type",
            value: Some(b"interop.put-reading.V1"),
        })
        .insert(NativeHeader {
            key: "sent-at",
            value: Some(b"2026-12-09 14:30:05:123456 Z"),
        })
        .insert(NativeHeader {
            key: "id",
            value: Some(b"11111111-2222-4333-8444-555555555555"),
        });
    let body = serde_json::to_vec(&PutReading {
        sensor: "sensor-7".into(),
        sequence: 9,
        note: None,
    })?;
    let owned = OwnedMessage::new(
        Some(body),
        Some(b"sensor-7".to_vec()),
        "orders.in".into(),
        Timestamp::CreateTime(now.timestamp_millis()),
        4,
        88,
        Some(headers),
    );
    let dlq = codec.encode_dead_letter(
        &owned,
        Failure {
            exception_type: "System.InvalidOperationException",
            message: "INTEROP-FAIL-42",
            stack: "frame0\nframe1",
            failed_at: now,
            attempts: 2,
        },
        "kafka",
    )?;
    let raw_headers: Vec<(&str, Option<&[u8]>)> =
        dlq.headers.iter().map(|h| (h.name(), h.value())).collect();
    let decoded = codec.decode_parts(
        "wolverine-dead-letter-queue",
        0,
        1,
        dlq.key.as_deref(),
        dlq.value.as_deref(),
        &raw_headers,
        None,
        None,
    )?;
    let WolverineDecoded::Message(msg) = decoded.decoded else {
        return Err("expected decoded DLQ message".into());
    };
    let dlq_meta = msg.metadata.dlq.as_ref().ok_or("missing dlq headers")?;
    assert_eq!(
        dlq_meta.original_destination.as_deref(),
        Some("kafka://topic/orders.in")
    );
    assert_eq!(dlq_meta.original_partition, Some(4));
    assert_eq!(dlq_meta.original_offset, Some(88));
    Ok(())
}
