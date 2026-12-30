//! Offline unit and golden-vector tests for the opt-in Wolverine V6.62.0 wire
//! interoperability foundation (`feature = "wolverine-interop"`).
#![cfg(feature = "wolverine-interop")]
#![allow(clippy::unwrap_used)]

use std::sync::Arc;

use chrono::{DateTime, Utc};
use raddle::grouping::{Dispatch, GroupId};
use raddle::wire::{Envelope, EnvelopeLimits, EnvelopeMetadata, WireMessage};
use raddle_serialization::wolverine::binary::{
    self, FAILURE_ACKNOWLEDGEMENT_TYPE, FailureAcknowledgement, PING_MESSAGE_TYPE,
    RawBinaryEnvelope, WOLVERINE_INTRINSIC_MEDIA, WolverineBinaryLimits,
};
use raddle_serialization::wolverine::cloudevents::{
    CLOUDEVENTS_JSON_CONTENT_TYPE, CoalescedSignalRBatch, WolverineCloudEventsMapper,
    WolverineCloudEventsOptions, is_extension_attribute,
};
use raddle_serialization::wolverine::codecs::{
    NewtonsoftGraphCodec, NewtonsoftGraphPolicy, normalize_newtonsoft_graph_to_value,
};
use raddle_serialization::wolverine::identity::{
    SqsIdentityKind, cloudevents_stable_id, from_dotnet_guid_bytes, jetstream_message_identity,
    kafka_record_identity, pubsub_message_identity, redis_stream_entry_identity,
    select_sqs_identity_source, sqs_message_identity, to_dotnet_guid_bytes,
};
use raddle_serialization::wolverine::metadata::{
    DuplicateHeaderPolicy, MAX_EXCEPTION_STACK_CHARS, PROTOCOL_VERSION_KEY, PROTOCOL_VERSION_VALUE,
    RESERVED_BINARY_HEADERS, WireTimestampMode, WolverineDlqHeaders, WolverineMetadata,
    truncate_exception_stack,
};
use raddle_serialization::wolverine::timestamp::{
    BooleanWireStyle, TimestampWireFormat, dotnet_binary_to_utc, format_bool, format_timestamp,
    parse_binary_utc_timestamp, parse_bool, parse_broker_timestamp, parse_mqtt_timestamp,
    parse_rfc3339_utc, parse_sqlite_utc_timestamp, utc_to_dotnet_binary,
};
use raddle_serialization::wolverine::uri::{
    CustomSchemeKind, ReplyUriAllowlist, ReplyUriPrefix, SqlUriDialect, WolverineEndpointUri,
};
use raddle_serialization::wolverine::{
    WolverineAliasRegistry, WolverineControlKind, WolverineDecoded, WolverineEndpointBinding,
    WolverineError, WolverineJsonProfile, WolverineLimits, format_message_identity,
};
use raddle_serialization::{BodyCodec, EndpointCodecs, Limits, Registry};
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
struct GraphPair {
    first: GraphLeaf,
    second: GraphLeaf,
    tags: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct GraphLeaf {
    label: String,
    count: i32,
}

impl WireMessage for GraphPair {
    const NAME: &'static str = "interop.graph-pair";
    const VERSION: u32 = 1;
}

fn sample_utc() -> DateTime<Utc> {
    // 2026-12-09T14:30:05.1234567Z
    DateTime::from_timestamp(1_796_826_605, 123_456_700).unwrap()
}

fn sample_binding() -> (Arc<EndpointCodecs>, WolverineEndpointBinding) {
    let mut registry = Registry::default();
    registry.json::<PutReading>().unwrap();
    let codecs = Arc::new(EndpointCodecs::new(Arc::new(registry), Limits::default()).unwrap());
    let mut aliases = WolverineAliasRegistry::default();
    aliases
        .register_identity::<PutReading>("interop.put-reading", 1)
        .unwrap();
    let mut allowlist = ReplyUriAllowlist::new();
    allowlist
        .allow_prefix(ReplyUriPrefix::RabbitMqQueue {
            prefix: "wolverine.response.".into(),
        })
        .unwrap();
    let binding = WolverineEndpointBinding::new(
        Arc::new(aliases),
        Arc::clone(&codecs),
        WolverineLimits::default(),
        Arc::new(allowlist),
    )
    .unwrap();
    (codecs, binding)
}

#[test]
fn binary_single_and_batch_golden_layout_and_utf8_7bit_lengths() {
    let sent_at = sample_utc();
    let msg_id = Uuid::parse_str("11111111-2222-4333-8444-555555555555").unwrap();
    let conv_id = Uuid::parse_str("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee").unwrap();
    let long_utf8 = format!("München 🌐 {}", "ä".repeat(90)); // >180 UTF-8 bytes => 2-byte 7-bit length

    let mut meta = WolverineMetadata {
        id: Some(msg_id),
        message_type: Some("interop.put-reading.V1".into()),
        content_type: Some("application/json".into()),
        accepted_content_types: vec!["application/json".into(), "binary/protobuf".into()],
        sent_at: Some(sent_at),
        correlation_id: Some("corr/non-uuid-42".into()),
        conversation_id: Some(conv_id),
        source: Some("raddle://node-1".into()),
        destination: Some("rabbitmq://queue/orders".into()),
        reply_uri: Some("rabbitmq://queue/wolverine.response.a".into()),
        reply_requested: Some("interop.reading-receipt.V1".into()),
        ack_requested: true,
        is_response: false,
        saga_id: Some("saga-7".into()),
        parent_id: Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".into()),
        tenant_id: Some("tenant-a".into()),
        topic_name: Some("readings".into()),
        user_name: Some("operator".into()),
        group_id: Some("group-alpha".into()),
        deduplication_id: Some("dedup-1".into()),
        partition_key: Some("pk-7".into()),
        attempts: 2,
        time_to_send: Some(sent_at),
        keep_until: Some(sent_at),
        deliver_by: Some(sent_at),
        ..WolverineMetadata::default()
    };
    meta.foreign_headers
        .insert("X-Long-Utf8".into(), long_utf8.clone());
    // Must not appear inside binary frames even if placed in foreign_headers.
    meta.foreign_headers
        .insert(PROTOCOL_VERSION_KEY.into(), PROTOCOL_VERSION_VALUE.into());
    meta.foreign_headers
        .insert("sent-at".into(), "ignored".into());

    let headers = meta.to_binary_headers().unwrap();
    let keys: Vec<&str> = headers.iter().map(|(k, _)| k.as_str()).collect();
    // Exact EnvelopeSerializer.cs 24-key order (minus omitted `is-response = false`), then custom header.
    let expected_reserved: Vec<&str> = RESERVED_BINARY_HEADERS
        .iter()
        .copied()
        .filter(|k| *k != "is-response")
        .collect();
    assert_eq!(
        &keys[..expected_reserved.len()],
        expected_reserved.as_slice()
    );
    assert_eq!(keys.last(), Some(&"X-Long-Utf8"));
    assert!(!keys.contains(&"sent-at"));
    assert!(!keys.contains(&PROTOCOL_VERSION_KEY));

    let ack_val = headers
        .iter()
        .find(|(k, _)| k == "ack-requested")
        .map(|(_, v)| v.as_str());
    assert_eq!(ack_val, Some("True"));
    let tts_val = headers
        .iter()
        .find(|(k, _)| k == "time-to-send")
        .map(|(_, v)| v.as_str());
    assert_eq!(tts_val, Some("2026-12-09T14:30:05.1234567"));
    let deliver_val = headers
        .iter()
        .find(|(k, _)| k == "deliver-by")
        .map(|(_, v)| v.as_str());
    assert_eq!(deliver_val, Some("2026-12-09T14:30:05.1234567Z"));

    let raw = meta
        .to_raw_binary_envelope(
            sent_at,
            r#"{"sensor":"s1","sequence":42,"note":"München 🌐"}"#
                .as_bytes()
                .to_vec(),
        )
        .unwrap();
    let limits = WolverineBinaryLimits::default();
    let encoded = binary::encode_single(&raw, limits).unwrap();

    // Verify leading 8 bytes match exact .NET DateTime.UtcDateTime.ToBinary() i64LE.
    assert_eq!(&encoded[..8], &0x48df_5600_eaec_2b07_i64.to_le_bytes());

    let decoded = binary::decode_single(&encoded, limits).unwrap();
    assert_eq!(decoded, raw);

    let parsed_meta =
        WolverineMetadata::from_binary_envelope(&decoded, WolverineLimits::default()).unwrap();
    assert_eq!(parsed_meta.id, Some(msg_id));
    assert_eq!(parsed_meta.conversation_id, Some(conv_id));
    assert_eq!(
        parsed_meta.correlation_id.as_deref(),
        Some("corr/non-uuid-42")
    );
    assert_eq!(parsed_meta.attempts, 2);
    assert!(parsed_meta.ack_requested);
    assert!(!parsed_meta.is_response);
    assert_eq!(
        parsed_meta
            .foreign_headers
            .get("X-Long-Utf8")
            .map(String::as_str),
        Some(long_utf8.as_str())
    );

    let batch_bytes = binary::encode_batch(&[raw.clone(), raw.clone()], limits).unwrap();
    assert_eq!(&batch_bytes[..4], &2_i32.to_le_bytes());
    let decoded_batch = binary::decode_batch(&batch_bytes, limits).unwrap();
    assert_eq!(decoded_batch.len(), 2);
    assert_eq!(decoded_batch[0], raw);
    assert_eq!(decoded_batch[1], raw);
}

#[test]
fn binary_failure_acknowledgement_mixed_endian_guid_and_bounds() {
    let request_id = Uuid::parse_str("00112233-4455-6677-8899-aabbccddeeff").unwrap();
    let ack = FailureAcknowledgement {
        request_id,
        message: "handler exploded: München".into(),
    };
    let encoded = binary::encode_failure_ack(&ack, 1024).unwrap();
    assert_eq!(
        &encoded[..16],
        &[
            0x33, 0x22, 0x11, 0x00, 0x55, 0x44, 0x77, 0x66, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd,
            0xee, 0xff
        ]
    );
    assert_eq!(&encoded[16..], "handler exploded: München".as_bytes());
    let decoded = binary::decode_failure_ack(&encoded, 1024).unwrap();
    assert_eq!(decoded, ack);

    // Negative cases: truncated, nil GUID, invalid UTF-8, oversized.
    assert_eq!(
        binary::decode_failure_ack(&encoded[..15], 1024),
        Err(WolverineError::Malformed)
    );
    assert_eq!(
        binary::decode_failure_ack(&[0u8; 16], 1024),
        Err(WolverineError::Malformed)
    );
    let mut bad_utf8 = encoded[..16].to_vec();
    bad_utf8.extend_from_slice(&[0xFF, 0xFE]);
    assert_eq!(
        binary::decode_failure_ack(&bad_utf8, 1024),
        Err(WolverineError::Malformed)
    );
    assert_eq!(
        binary::decode_failure_ack(&encoded, 20),
        Err(WolverineError::Limits)
    );
}

#[test]
fn binary_rejects_truncation_bad_varints_trailing_bytes_local_kind_and_duplicate_reserved() {
    let limits = WolverineBinaryLimits::default();
    let valid = RawBinaryEnvelope {
        sent_at: sample_utc(),
        headers: vec![("id".into(), Uuid::new_v4().to_string())],
        body: b"{}".to_vec(),
    };
    let encoded = binary::encode_single(&valid, limits).unwrap();

    // Trailing byte refused.
    let mut with_trailing = encoded.clone();
    with_trailing.push(0x00);
    assert_eq!(
        binary::decode_single(&with_trailing, limits),
        Err(WolverineError::Malformed)
    );

    // Truncated single refused.
    assert_eq!(
        binary::decode_single(&encoded[..encoded.len() - 1], limits),
        Err(WolverineError::Malformed)
    );

    // Local DateTime kind (bit 63 set: 0b10) refused.
    let mut local_kind = encoded.clone();
    local_kind[..8].copy_from_slice(&i64::MIN.to_le_bytes());
    assert_eq!(
        binary::decode_single(&local_kind, limits),
        Err(WolverineError::Malformed)
    );

    // Negative header count refused.
    let mut neg_headers = Vec::new();
    neg_headers.extend_from_slice(&0x48df_5600_eaec_2b07_i64.to_le_bytes());
    neg_headers.extend_from_slice(&(-1_i32).to_le_bytes());
    neg_headers.extend_from_slice(&0_i32.to_le_bytes());
    assert_eq!(
        binary::decode_single(&neg_headers, limits),
        Err(WolverineError::Malformed)
    );

    // Overflowing 5th-byte varint (sets sign bit 31) and 6-byte varint refused.
    for bad_varint in [
        vec![0x80u8, 0x80, 0x80, 0x80, 0x08],
        vec![0x80u8, 0x80, 0x80, 0x80, 0x80, 0x01],
    ] {
        let mut frame = Vec::new();
        frame.extend_from_slice(&0x48df_5600_eaec_2b07_i64.to_le_bytes());
        frame.extend_from_slice(&1_i32.to_le_bytes());
        frame.extend_from_slice(&bad_varint);
        frame.extend_from_slice(&[0u8; 8]);
        assert_eq!(
            binary::decode_single(&frame, limits),
            Err(WolverineError::Malformed)
        );
    }

    // Batch pre-allocation check rejects absurd count before allocating.
    let mut fake_batch = Vec::new();
    fake_batch.extend_from_slice(&500_i32.to_le_bytes());
    fake_batch.extend_from_slice(&[0u8; 16]);
    assert_eq!(
        binary::decode_batch(&fake_batch, limits),
        Err(WolverineError::Malformed)
    );

    // Duplicate reserved header refused both on encode and decode.
    let dup = RawBinaryEnvelope {
        sent_at: sample_utc(),
        headers: vec![
            ("id".into(), Uuid::new_v4().to_string()),
            ("id".into(), Uuid::new_v4().to_string()),
        ],
        body: b"{}".to_vec(),
    };
    assert_eq!(
        binary::encode_single(&dup, limits),
        Err(WolverineError::Reserved)
    );
    let permissive = WolverineBinaryLimits {
        reject_duplicate_reserved: false,
        ..limits
    };
    let dup_bytes = binary::encode_single(&dup, permissive).unwrap();
    assert_eq!(
        binary::decode_single(&dup_bytes, limits),
        Err(WolverineError::Reserved)
    );

    // Tight limits reject oversized body and oversized header value.
    let tight = WolverineBinaryLimits {
        max_body_bytes: 1,
        ..limits
    };
    assert_eq!(
        binary::decode_single(&encoded, tight),
        Err(WolverineError::Limits)
    );
}

#[test]
fn v7_broker_timestamp_round_trips_ticks_without_changing_legacy_or_binary() {
    let dt = sample_utc();
    let v7 = format_timestamp(dt, TimestampWireFormat::BrokerDateTimeOffset);
    assert_eq!(v7, "2026-12-09T14:30:05.1234567+00:00");
    assert_eq!(parse_broker_timestamp(&v7).unwrap(), dt);
    let legacy = format_timestamp(dt, TimestampWireFormat::BrokerTransportHeader);
    assert_eq!(legacy, "2026-12-09 14:30:05:123456 Z");
    assert_eq!(
        parse_broker_timestamp(&legacy)
            .unwrap()
            .timestamp_subsec_nanos(),
        123_456_000
    );
    let binary = format_timestamp(dt, TimestampWireFormat::BinaryUtcNoOffset);
    assert_eq!(binary, "2026-12-09T14:30:05.1234567");
    assert_eq!(parse_binary_utc_timestamp(&binary).unwrap(), dt);
}

#[test]
fn timestamps_and_booleans_cover_all_five_v662_wire_formats() {
    let dt = sample_utc();

    let broker = format_timestamp(dt, TimestampWireFormat::BrokerTransportHeader);
    assert_eq!(broker, "2026-12-09 14:30:05:123456 Z");
    let broker_parsed = parse_broker_timestamp(&broker).unwrap();
    assert_eq!(
        broker_parsed,
        DateTime::from_timestamp(1_796_826_605, 123_456_000).unwrap()
    );

    let rfc = format_timestamp(dt, TimestampWireFormat::Rfc3339RoundTrip);
    assert_eq!(rfc, "2026-12-09T14:30:05.1234567Z");
    assert_eq!(parse_rfc3339_utc(&rfc).unwrap(), dt);
    assert_eq!(parse_broker_timestamp(&rfc).unwrap(), dt);

    let bin_no_offset = format_timestamp(dt, TimestampWireFormat::BinaryUtcNoOffset);
    assert_eq!(bin_no_offset, "2026-12-09T14:30:05.1234567");
    assert_eq!(parse_binary_utc_timestamp(&bin_no_offset).unwrap(), dt);
    assert_eq!(parse_binary_utc_timestamp(&rfc).unwrap(), dt);

    let sqlite = format_timestamp(dt, TimestampWireFormat::SqliteUtcJulianday);
    assert_eq!(sqlite, "2026-12-09 14:30:05.1234567");
    assert_eq!(parse_sqlite_utc_timestamp(&sqlite).unwrap(), dt);
    assert_eq!(parse_sqlite_utc_timestamp(&rfc).unwrap(), dt);

    // MQTT 5 accepts RFC 3339, broker format, and .NET CultureInfo.InvariantCulture DateTimeOffset.
    let sec_only = DateTime::from_timestamp(1_796_826_605, 0).unwrap();
    assert_eq!(parse_mqtt_timestamp(&rfc).unwrap(), dt);
    assert_eq!(parse_mqtt_timestamp(&broker).unwrap(), broker_parsed);
    assert_eq!(
        parse_mqtt_timestamp("12/09/2026 14:30:05 +00:00").unwrap(),
        sec_only
    );
    assert_eq!(
        parse_mqtt_timestamp("12/09/2026 06:30:05 -08:00").unwrap(),
        sec_only
    );

    // .NET DateTime.ToBinary() full range (including pre-1970 year 0001) and kind checks.
    assert_eq!(utc_to_dotnet_binary(dt).unwrap(), 0x48df_5600_eaec_2b07_i64);
    assert_eq!(dotnet_binary_to_utc(0x48df_5600_eaec_2b07_i64).unwrap(), dt);
    // 0001-01-01T00:00:00.5000000Z
    let pre_unix = DateTime::from_timestamp(-62_135_596_800, 500_000_000).unwrap();
    let pre_unix_bin = utc_to_dotnet_binary(pre_unix).unwrap();
    assert_eq!(dotnet_binary_to_utc(pre_unix_bin).unwrap(), pre_unix);
    // Unspecified kind (0b00) accepted as UTC; Local kinds (0b10, 0b11) rejected.
    assert_eq!(
        dotnet_binary_to_utc(621_355_968_000_000_000_i64).unwrap(),
        DateTime::from_timestamp(0, 0).unwrap()
    );
    assert_eq!(
        dotnet_binary_to_utc((0x8000_0000_0000_0000_u64) as i64),
        Err(WolverineError::Malformed)
    );
    assert_eq!(
        dotnet_binary_to_utc((0xC000_0000_0000_0000_u64) as i64),
        Err(WolverineError::Malformed)
    );

    assert_eq!(
        format_bool(true, BooleanWireStyle::BinaryCapitalized),
        "True"
    );
    assert_eq!(format_bool(true, BooleanWireStyle::BrokerLowercase), "true");
    assert_eq!(parse_bool("True"), Ok(true));
    assert_eq!(parse_bool("true"), Ok(true));
    assert_eq!(parse_bool("False"), Ok(false));
    assert_eq!(parse_bool("false"), Ok(false));
    assert_eq!(parse_bool("1"), Err(WolverineError::Malformed));
}

#[test]
fn metadata_sidecar_preserves_foreign_fields_dlq_stack_and_protocol_version_stripping() {
    let overlong_stack = format!(
        "at App.Run()\n{}",
        "x".repeat(MAX_EXCEPTION_STACK_CHARS + 50)
    );
    let truncated = truncate_exception_stack(&overlong_stack);
    assert_eq!(truncated.chars().count(), MAX_EXCEPTION_STACK_CHARS + 15);
    assert!(truncated.ends_with("... (truncated)"));

    let req_id = Uuid::new_v4();
    let resp_id = Uuid::new_v4();
    let mut meta = WolverineMetadata {
        id: Some(req_id),
        message_type: Some("interop.put-reading.V1".into()),
        sent_at: Some(sample_utc()),
        correlation_id: Some("free-form-correlation/abc".into()),
        causation_id: Some("cause-99".into()),
        ack_requested: true,
        dlq: Some(WolverineDlqHeaders {
            exception_type: Some("System.InvalidOperationException".into()),
            exception_message: Some("boom".into()),
            exception_stack: Some(overlong_stack),
            failed_at_unix_ms: Some(1_796_826_605_123),
            original_destination: Some("kafka://topic/orders".into()),
            original_partition: Some(3),
            original_offset: Some(42),
            failure_group: Some("validation".into()),
            failure_title: Some("Bad reading".into()),
        }),
        ..WolverineMetadata::default()
    };
    // Add 40 mixed-case foreign headers (> native Envelope::validate 32-header cap).
    for i in 0..40 {
        meta.foreign_headers
            .insert(format!("X-Foreign-Header-{i:02}"), format!("val-{i}"));
    }

    let broker_headers = meta.to_broker_headers(true).unwrap();
    assert!(
        broker_headers
            .iter()
            .any(|(k, v)| k == PROTOCOL_VERSION_KEY && v == PROTOCOL_VERSION_VALUE)
    );
    assert!(
        broker_headers
            .iter()
            .any(|(k, v)| k == "ack-requested" && v == "true")
    );
    let mqtt_headers = meta.to_broker_headers(false).unwrap();
    assert!(!mqtt_headers.iter().any(|(k, _)| k == PROTOCOL_VERSION_KEY));

    let parsed = WolverineMetadata::from_wire_headers(
        broker_headers.iter().map(|(k, v)| (k.as_str(), v.as_str())),
        WireTimestampMode::Broker,
        DuplicateHeaderPolicy::RejectReserved,
        WolverineLimits::default(),
    )
    .unwrap();
    assert!(!parsed.foreign_headers.contains_key(PROTOCOL_VERSION_KEY));
    assert_eq!(parsed.foreign_headers.len(), 40);
    assert_eq!(
        parsed.correlation_id.as_deref(),
        Some("free-form-correlation/abc")
    );
    assert_eq!(parsed.causation_id.as_deref(), Some("cause-99"));
    let dlq = parsed.dlq.as_ref().unwrap();
    assert_eq!(dlq.exception_stack.as_deref(), Some(truncated.as_str()));
    assert_eq!(
        dlq.original_destination.as_deref(),
        Some("kafka://topic/orders")
    );
    assert_eq!(dlq.original_partition, Some(3));
    assert_eq!(dlq.original_offset, Some(42));

    // Reject unknown protocol version.
    assert_eq!(
        WolverineMetadata::from_wire_headers(
            [(PROTOCOL_VERSION_KEY, "2.0")],
            WireTimestampMode::Broker,
            DuplicateHeaderPolicy::RejectReserved,
            WolverineLimits::default(),
        ),
        Err(WolverineError::Unsupported)
    );

    // LastWins vs RejectReserved duplicate policy.
    let dup_headers = [("tenant-id", "first"), ("tenant-id", "second")];
    assert_eq!(
        WolverineMetadata::from_wire_headers(
            dup_headers,
            WireTimestampMode::Broker,
            DuplicateHeaderPolicy::RejectReserved,
            WolverineLimits::default(),
        ),
        Err(WolverineError::Reserved)
    );
    let last_wins = WolverineMetadata::from_wire_headers(
        dup_headers,
        WireTimestampMode::Broker,
        DuplicateHeaderPolicy::LastWins,
        WolverineLimits::default(),
    )
    .unwrap();
    assert_eq!(last_wins.tenant_id.as_deref(), Some("second"));

    let response_meta = WolverineMetadata::for_response(&parsed, req_id, resp_id, sample_utc());
    assert_eq!(response_meta.id, Some(resp_id));
    assert_eq!(response_meta.conversation_id, Some(req_id));
    assert_eq!(
        response_meta.correlation_id.as_deref(),
        Some("free-form-correlation/abc")
    );
    assert!(response_meta.is_response);
}

#[test]
fn endpoint_binding_preserves_dispatch_while_native_encode_body_still_refuses() {
    assert_eq!(
        format_message_identity("interop.put-reading", 1).unwrap(),
        "interop.put-reading.V1"
    );
    assert_eq!(
        format_message_identity("interop.put-reading", 0).unwrap(),
        "interop.put-reading"
    );

    let (codecs, binding) = sample_binding();
    let binding = binding
        .with_allowlisted_native_header("x-safe-tag")
        .unwrap();

    let payload = PutReading {
        sensor: "sensor-7".into(),
        sequence: 42,
        note: Some("München 🌐".into()),
    };
    let envelope = Envelope::with_identity(Uuid::new_v4(), sample_utc(), &payload)
        .unwrap()
        .with_header("x-safe-tag".into(), "ok".into())
        .unwrap()
        .with_dispatch(Dispatch::resolved(
            Some(GroupId::new("tenant-42")),
            Some("pk-9".into()),
        ))
        .unwrap();

    // Native EndpointCodecs::encode_body still refuses Dispatch unchanged.
    assert!(codecs.encode_body(&envelope, "application/json").is_err());

    let mut meta = WolverineMetadata {
        correlation_id: Some("not-a-uuid".into()),
        tenant_id: Some("untrusted-wire-tenant".into()),
        ..WolverineMetadata::default()
    };
    meta.foreign_headers
        .insert("X-Mixed-Case".into(), "kept-in-sidecar".into());

    let frame = binding
        .encode_binary_single(&envelope, &meta, None)
        .unwrap();
    let decoded = binding.decode_binary_single(&frame).unwrap();
    let WolverineDecoded::Message(msg) = decoded else {
        panic!("expected typed message");
    };
    assert_eq!(msg.envelope.id(), envelope.id());
    assert_eq!(msg.envelope.decode::<PutReading>().unwrap(), payload);
    assert_eq!(
        msg.envelope
            .dispatch()
            .and_then(Dispatch::group)
            .map(GroupId::as_str),
        Some("tenant-42")
    );
    assert_eq!(
        msg.envelope.dispatch().and_then(Dispatch::partition_key),
        Some("pk-9")
    );
    // Allowlisted native header was copied; mixed-case header stayed only in sidecar.
    assert_eq!(
        msg.envelope.headers().get("x-safe-tag").map(String::as_str),
        Some("ok")
    );
    assert!(!msg.envelope.headers().contains_key("X-Mixed-Case"));
    assert_eq!(
        msg.metadata
            .foreign_headers
            .get("X-Mixed-Case")
            .map(String::as_str),
        Some("kept-in-sidecar")
    );
    assert_eq!(msg.metadata.correlation_id.as_deref(), Some("not-a-uuid"));

    // Control and intrinsic short-circuits bypass typed body decoding.
    let ping_meta = WolverineMetadata {
        message_type: Some(PING_MESSAGE_TYPE.into()),
        ..WolverineMetadata::default()
    };
    assert!(matches!(
        binding
            .decode_wire_parts(ping_meta, None, &[], None, None)
            .unwrap(),
        WolverineDecoded::Control {
            kind: WolverineControlKind::Ping,
            ..
        }
    ));

    let mqtt_clear = binding
        .decode_wire_parts(
            WolverineMetadata::default(),
            Some("binary/intrinsic"),
            &[],
            None,
            None,
        )
        .unwrap();
    assert!(matches!(
        mqtt_clear,
        WolverineDecoded::Control {
            kind: WolverineControlKind::MqttIntrinsicClear,
            ..
        }
    ));

    let req_id = Uuid::new_v4();
    let ack_body = binary::encode_failure_ack(
        &FailureAcknowledgement {
            request_id: req_id,
            message: "remote failed".into(),
        },
        1024,
    )
    .unwrap();
    let fail_meta = WolverineMetadata {
        message_type: Some(FAILURE_ACKNOWLEDGEMENT_TYPE.into()),
        conversation_id: Some(req_id),
        ..WolverineMetadata::default()
    };
    let fail_decoded = binding
        .decode_wire_parts(
            fail_meta,
            Some(WOLVERINE_INTRINSIC_MEDIA),
            &ack_body,
            None,
            None,
        )
        .unwrap();
    assert!(matches!(
        fail_decoded,
        WolverineDecoded::FailureAck { ack, .. } if ack.request_id == req_id && ack.message == "remote failed"
    ));

    let empty_ack_meta = WolverineMetadata {
        is_response: true,
        conversation_id: Some(req_id),
        ..WolverineMetadata::default()
    };
    assert!(matches!(
        binding
            .decode_wire_parts(empty_ack_meta, None, &[], None, None)
            .unwrap(),
        WolverineDecoded::EmptyAck(_)
    ));

    assert!(matches!(
        binding.decode_kafka_tombstone(WolverineMetadata::default()),
        WolverineDecoded::Control {
            kind: WolverineControlKind::KafkaTombstone,
            ..
        }
    ));

    // Absent message-type refused unless default_receive is explicitly configured.
    let body_json = serde_json::to_vec(&payload).unwrap();
    let missing_type_meta = WolverineMetadata {
        id: Some(Uuid::new_v4()),
        sent_at: Some(sample_utc()),
        ..WolverineMetadata::default()
    };
    assert!(matches!(
        binding.decode_wire_parts(
            missing_type_meta.clone(),
            Some("application/json"),
            &body_json,
            None,
            None
        ),
        Err(WolverineError::Unsupported)
    ));
    let default_aliases = WolverineAliasRegistry::default()
        .with_default_receive::<PutReading>()
        .unwrap();
    let raw_binding = WolverineEndpointBinding::new(
        Arc::new(default_aliases),
        codecs,
        WolverineLimits::default(),
        Arc::new(ReplyUriAllowlist::new()),
    )
    .unwrap();
    assert!(matches!(
        raw_binding
            .decode_wire_parts(
                missing_type_meta,
                Some("application/json"),
                &body_json,
                None,
                None
            )
            .unwrap(),
        WolverineDecoded::Message(_)
    ));

    // Protected raddle-aes envelopes cannot cross plaintext Wolverine bindings.
    let protected = Envelope::from_parts(
        EnvelopeMetadata {
            id: Uuid::new_v4(),
            contract: PutReading::NAME.to_owned(),
            version: PutReading::VERSION,
            created_at: sample_utc(),
            correlation_id: None,
            causation_id: None,
            headers: Default::default(),
        },
        serde_json::json!({"format": "raddle-aes-gcm-v1", "ciphertext": "abc"}),
        EnvelopeLimits::default(),
    )
    .unwrap();
    assert_eq!(
        binding.encode_wire_parts(&protected, &WolverineMetadata::default(), None),
        Err(WolverineError::UnsupportedProtection)
    );
}

#[test]
fn canonical_uris_and_deny_by_default_reply_allowlist() {
    let valid_cases = [
        "rabbitmq://queue/orders",
        "rabbitmq://exchange/events",
        "rabbitmq://topic/events/order.created",
        "rabbitmq://exchange/events/routing/order.created",
        "kafka://topic/orders",
        "redis://stream/0/orders-stream",
        "nats://subject/wolverine.response.node1",
        "mqtt://topic/sensors/floor1/temp",
        "pubsub://demo-proj/orders-topic",
        "pubsub://demo-proj/orders-topic/orders-sub",
        "sqs://orders.fifo",
        "sns://alerts.fifo",
        "asb://queue/orders%2Fpriority",
        "asb://topic/events%2Fv1",
        "asb://topic/events%2Fv1/sub%2F1",
        "postgresql://orders",
        "postgresql://orders/main",
        "mysql://orders/wolverine_queues",
        "sqlite://orders",
        "dbcontrol://node-42",
    ];
    for raw in valid_cases {
        let parsed = WolverineEndpointUri::parse(raw).unwrap();
        assert_eq!(parsed.to_string(), raw);
    }

    // Named custom protocols parse cleanly via parse_with_custom_scheme.
    let custom_nats = WolverineEndpointUri::parse_with_custom_scheme(
        "edge-nats://subject/replies.1",
        CustomSchemeKind::Nats,
    )
    .unwrap();
    assert_eq!(custom_nats.to_string(), "edge-nats://subject/replies.1");

    // ASB unescaping preserves '/' inside entity names.
    let asb = WolverineEndpointUri::parse("asb://queue/orders%2Fpriority").unwrap();
    assert_eq!(
        asb,
        WolverineEndpointUri::AzureServiceBusQueue {
            queue: "orders/priority".into()
        }
    );

    // Listen-only subscription URIs are never reply-capable.
    let ps_sub = WolverineEndpointUri::parse("pubsub://demo-proj/orders/sub").unwrap();
    assert!(!ps_sub.is_reply_capable());
    let asb_sub = WolverineEndpointUri::parse("asb://topic/t/s").unwrap();
    assert!(!asb_sub.is_reply_capable());

    // Malformed / unsafe URIs rejected cleanly.
    for bad in [
        "",
        "queue/orders",
        "rabbitmq://queue/orders?durable=true",
        "rabbitmq://queue/orders#frag",
        "rabbitmq://user@queue/orders",
        "sqs://orders/",
        "redis://stream/0/bad/stream",
        "redis://stream/-1/orders",
        "asb://queue/bad%ZZ",
        "http://127.0.0.1/ssrf",
    ] {
        assert!(
            WolverineEndpointUri::parse(bad).is_err(),
            "should fail: {bad}"
        );
    }

    // Deny-by-default allowlist.
    let mut allowlist = ReplyUriAllowlist::new();
    assert!(allowlist.is_empty());
    assert_eq!(
        allowlist.validate_str("rabbitmq://queue/wolverine.response.1"),
        Err(WolverineError::UnallowlistedReplyUri)
    );
    assert_eq!(
        allowlist.allow_exact(ps_sub),
        Err(WolverineError::Configuration)
    );
    assert_eq!(
        allowlist.allow_prefix(ReplyUriPrefix::RabbitMqQueue {
            prefix: String::new(),
        }),
        Err(WolverineError::Configuration)
    );

    allowlist
        .allow_prefix(ReplyUriPrefix::RabbitMqQueue {
            prefix: "wolverine.response.".into(),
        })
        .unwrap();
    allowlist
        .allow_prefix(ReplyUriPrefix::PubSubTopic {
            project: "demo-proj".into(),
            topic_prefix: "reply-".into(),
        })
        .unwrap();
    allowlist
        .allow_prefix(ReplyUriPrefix::SqlQueue {
            dialect: SqlUriDialect::Postgresql,
            database: Some("main".into()),
            queue_prefix: "replies_".into(),
        })
        .unwrap();

    assert!(
        allowlist
            .validate_str("rabbitmq://queue/wolverine.response.node1")
            .is_ok()
    );
    assert!(allowlist.validate_str("pubsub://demo-proj/reply-1").is_ok());
    assert!(
        allowlist
            .validate_str("postgresql://replies_1/main")
            .is_ok()
    );
    // Reject cross-project, listen-only 3-segment, unlisted, and malformed URIs.
    for denied in [
        "rabbitmq://queue/other.queue",
        "pubsub://other-proj/reply-1",
        "pubsub://demo-proj/reply-1/sub-1",
        "postgresql://replies_1/other_db",
        "not a uri",
    ] {
        assert_eq!(
            allowlist.validate_str(denied),
            Err(WolverineError::UnallowlistedReplyUri),
            "should be denied: {denied}"
        );
    }
}

#[test]
fn cloudevents_projection_and_signalr_coalesced_batch() {
    assert!(is_extension_attribute("region"));
    assert!(!is_extension_attribute("UpperCase"));
    assert!(!is_extension_attribute("tenantid"));
    assert!(!is_extension_attribute("message-type"));
    assert!(!is_extension_attribute("sent-at"));
    assert!(!is_extension_attribute(PROTOCOL_VERSION_KEY));

    let (_codecs, binding) = sample_binding();
    let binding = Arc::new(binding);
    let strict_mapper = WolverineCloudEventsMapper::new(
        Arc::clone(&binding),
        WolverineCloudEventsOptions::default(),
    )
    .unwrap();

    let payload = PutReading {
        sensor: "s-1".into(),
        sequence: 9,
        note: Some("ok".into()),
    };
    let envelope = Envelope::with_identity(Uuid::new_v4(), sample_utc(), &payload).unwrap();
    let mut meta = WolverineMetadata {
        source: Some("/orders/service".into()),
        topic_name: Some("readings".into()),
        tenant_id: Some("tenant-1".into()),
        correlation_id: Some("trace-abc".into()),
        parent_id: Some("00-parent".into()),
        ..WolverineMetadata::default()
    };
    meta.foreign_headers
        .insert("region".into(), "us-west".into());
    meta.foreign_headers
        .insert("UpperIgnored".into(), "filtered".into());

    let encoded = strict_mapper.encode_structured(&envelope, &meta).unwrap();
    let json: serde_json::Value = serde_json::from_slice(&encoded).unwrap();
    assert_eq!(json["specversion"], "1.0");
    assert_eq!(json["datacontenttype"], CLOUDEVENTS_JSON_CONTENT_TYPE);
    assert_eq!(json["type"], "interop.put-reading.V1");
    assert_eq!(json["region"], "us-west");
    assert!(json.get("UpperIgnored").is_none());

    let WolverineDecoded::Message(decoded) =
        strict_mapper.decode_structured(&encoded, None).unwrap()
    else {
        panic!("expected message");
    };
    assert_eq!(decoded.envelope.id(), envelope.id());
    assert_eq!(decoded.envelope.decode::<PutReading>().unwrap(), payload);
    assert_eq!(decoded.metadata.topic_name.as_deref(), Some("readings"));
    assert_eq!(decoded.metadata.tenant_id.as_deref(), Some("tenant-1"));
    assert_eq!(
        decoded.metadata.correlation_id.as_deref(),
        Some("trace-abc")
    );
    assert_eq!(
        decoded
            .metadata
            .foreign_headers
            .get("region")
            .map(String::as_str),
        Some("us-west")
    );

    // Non-GUID id rejected by default, deterministically mapped when opted in.
    let non_guid = br#"{
        "specversion":"1.0",
        "id":"evt-42",
        "source":"/orders/service",
        "type":"interop.put-reading.V1",
        "time":"2026-12-09T14:30:05.1234567Z",
        "datacontenttype":"application/json; charset=utf-8",
        "data":{"sensor":"s-1","sequence":9,"note":"ok"}
    }"#;
    assert_eq!(
        strict_mapper.decode_structured(non_guid, None).unwrap_err(),
        WolverineError::Malformed
    );
    let fallback_mapper = WolverineCloudEventsMapper::new(
        binding,
        WolverineCloudEventsOptions {
            allow_non_guid_id: true,
            ..WolverineCloudEventsOptions::default()
        },
    )
    .unwrap();
    let WolverineDecoded::Message(mapped) =
        fallback_mapper.decode_structured(non_guid, None).unwrap()
    else {
        panic!("expected message");
    };
    assert_eq!(
        mapped.envelope.id(),
        Uuid::parse_str("5cc2d15d-1c92-5463-8421-548ae57e7f46").unwrap()
    );

    // Reserved Wolverine header smuggled as CloudEvents extension fails closed.
    let smuggled = br#"{
        "specversion":"1.0",
        "id":"11111111-2222-4333-8444-555555555555",
        "source":"/orders/service",
        "type":"interop.put-reading.V1",
        "time":"2026-12-09T14:30:05.1234567Z",
        "message-type":"spoofed",
        "data":{"sensor":"s-1","sequence":9,"note":"ok"}
    }"#;
    assert_eq!(
        strict_mapper.decode_structured(smuggled, None).unwrap_err(),
        WolverineError::Reserved
    );

    // SignalR coalesced batch framing.
    let batch = CoalescedSignalRBatch {
        items: vec![String::from_utf8(encoded).unwrap()],
    };
    let wire = batch.encode(WolverineLimits::default()).unwrap();
    assert!(wire.contains("\"wolverineBatch\":true"));
    assert_eq!(
        CoalescedSignalRBatch::decode(&wire, WolverineLimits::default()).unwrap(),
        batch
    );
    // Valid empty wrapper is accepted as a clean no-op per S2 spec; empty string items are still rejected.
    assert_eq!(
        CoalescedSignalRBatch::decode(
            r#"{"wolverineBatch":true,"items":[]}"#,
            WolverineLimits::default()
        )
        .unwrap(),
        CoalescedSignalRBatch { items: Vec::new() }
    );
    assert_eq!(
        CoalescedSignalRBatch::decode(
            r#"{"wolverineBatch":true,"items":[""]}"#,
            WolverineLimits::default()
        ),
        Err(WolverineError::Malformed)
    );
    assert_eq!(
        CoalescedSignalRBatch::decode(
            r#"{"wolverineBatch":false,"items":["{}"]}"#,
            WolverineLimits::default()
        ),
        Err(WolverineError::Malformed)
    );
    assert_eq!(
        CoalescedSignalRBatch::decode(
            r#"{"wolverineBatch":true,"items":["{}"],"extra":1}"#,
            WolverineLimits::default()
        ),
        Err(WolverineError::Malformed)
    );
}

#[test]
fn deterministic_identity_helpers_match_verified_v662_golden_vectors() {
    let guid = Uuid::parse_str("00112233-4455-6677-8899-aabbccddeeff").unwrap();
    let le = to_dotnet_guid_bytes(guid);
    assert_eq!(
        le,
        [
            0x33, 0x22, 0x11, 0x00, 0x55, 0x44, 0x77, 0x66, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd,
            0xee, 0xff
        ]
    );
    assert_eq!(from_dotnet_guid_bytes(le), guid);

    assert_eq!(
        kafka_record_identity(
            "localhost:9092",
            Some("tenant-a"),
            "group-1",
            "orders",
            3,
            42
        ),
        Uuid::parse_str("d0664c2f-35fe-57c7-9280-1dd716fd62bc").unwrap()
    );
    // Length-prefixed preimage prevents concatenation collisions ("ab"+"c" != "a"+"bc").
    assert_ne!(
        kafka_record_identity("ab", None, "c", "t", 0, 0),
        kafka_record_identity("a", None, "bc", "t", 0, 0)
    );

    assert_eq!(
        redis_stream_entry_identity(
            "127.0.0.1:6379",
            None,
            2,
            "cg-1",
            "orders-stream",
            "1733750000000-0"
        ),
        Uuid::parse_str("d9821069-d8b9-58b6-806d-3ceec98bea8b").unwrap()
    );

    assert_eq!(
        jetstream_message_identity(
            "nats",
            Some("tenant-b"),
            "ORDERS",
            639_000_000_000_000_000,
            "worker-1",
            99
        ),
        Uuid::parse_str("86a097fc-13c3-53aa-ac0a-a821163ce8c8").unwrap()
    );

    assert_eq!(
        select_sqs_identity_source(Some("sns-1"), Some("frag-1"), Some("sqs-1")),
        (SqsIdentityKind::Sns, Some("sns-1"))
    );
    assert_eq!(
        select_sqs_identity_source(Some("   "), Some("frag-1"), Some("sqs-1")),
        (SqsIdentityKind::Fragments, Some("frag-1"))
    );
    assert_eq!(
        select_sqs_identity_source(None, None, Some("sqs-1")),
        (SqsIdentityKind::Sqs, Some("sqs-1"))
    );
    assert_eq!(
        sqs_message_identity(
            "sqs://localhost:4566",
            None,
            "orders.fifo",
            SqsIdentityKind::Sns,
            Some("sns-msg-123")
        ),
        Uuid::parse_str("e0b612f8-626b-557e-832c-c069c17b964e").unwrap()
    );

    assert_eq!(
        pubsub_message_identity("projects/demo/subscriptions/orders-sub", "msg-77"),
        Uuid::parse_str("6ca01319-a3e8-3a0f-9871-80ef414ecb84").unwrap()
    );

    let ce = cloudevents_stable_id(Some("/orders/service"), Some("evt-42"));
    assert_eq!(
        ce,
        Uuid::parse_str("5cc2d15d-1c92-5463-8421-548ae57e7f46").unwrap()
    );
    assert_eq!(ce.get_version_num(), 5);
    assert_eq!(ce.get_variant(), uuid::Variant::RFC4122);
}

#[test]
fn newtonsoft_graph_policy_resolves_shared_dag_and_rejects_unsafe_graphs() {
    let mut policy = NewtonsoftGraphPolicy::new();
    policy
        .allow_type("Phase2.Contracts.GraphPair, Phase2.Contracts")
        .unwrap();
    policy
        .allow_type("Phase2.Contracts.GraphLeaf, Phase2.Contracts")
        .unwrap();

    let shared_dag = br#"{
        "$id":"1",
        "$type":"Phase2.Contracts.GraphPair, Phase2.Contracts",
        "first":{"$id":"2","$type":"Phase2.Contracts.GraphLeaf, Phase2.Contracts","label":"shared","count":7},
        "second":{"$ref":"2"},
        "tags":{"$id":"3","$values":["alpha","beta"]}
    }"#;

    let codec = NewtonsoftGraphCodec::new(policy.clone()).unwrap();
    let decoded: GraphPair = codec.decode(shared_dag, Limits::default()).unwrap();
    assert_eq!(decoded.first, decoded.second);
    assert_eq!(decoded.first.label, "shared");
    assert_eq!(decoded.tags, vec!["alpha", "beta"]);

    // Also works through WolverineEndpointBinding with WolverineJsonProfile::NewtonsoftGraph.
    let mut registry = Registry::default();
    registry.json::<GraphPair>().unwrap();
    let codecs = Arc::new(EndpointCodecs::new(Arc::new(registry), Limits::default()).unwrap());
    let mut aliases = WolverineAliasRegistry::default();
    aliases
        .register_identity::<GraphPair>("interop.graph-pair", 1)
        .unwrap();
    let binding = WolverineEndpointBinding::new(
        Arc::new(aliases),
        codecs,
        WolverineLimits::default(),
        Arc::new(ReplyUriAllowlist::new()),
    )
    .unwrap()
    .with_json_profile(WolverineJsonProfile::NewtonsoftGraph(policy.clone()))
    .unwrap();
    let meta = WolverineMetadata {
        id: Some(Uuid::new_v4()),
        message_type: Some("interop.graph-pair.V1".into()),
        sent_at: Some(sample_utc()),
        ..WolverineMetadata::default()
    };
    let WolverineDecoded::Message(msg) = binding
        .decode_wire_parts(meta, Some("application/json"), shared_dag, None, None)
        .unwrap()
    else {
        panic!("expected message");
    };
    assert_eq!(msg.envelope.decode::<GraphPair>().unwrap(), decoded);

    // Unallowlisted $type rejected.
    let bad_type = br#"{"$type":"System.Diagnostics.Process, System","x":1}"#;
    assert_eq!(
        normalize_newtonsoft_graph_to_value(bad_type, &policy, Limits::default()),
        Err(WolverineError::Unsupported)
    );

    // Dangling $ref rejected.
    let dangling = br#"{"first":{"$ref":"999"}}"#;
    assert_eq!(
        normalize_newtonsoft_graph_to_value(dangling, &policy, Limits::default()),
        Err(WolverineError::Malformed)
    );

    // Duplicate $id rejected.
    let dup_id = br#"{"a":{"$id":"1","v":1},"b":{"$id":"1","v":2}}"#;
    assert_eq!(
        normalize_newtonsoft_graph_to_value(dup_id, &policy, Limits::default()),
        Err(WolverineError::Malformed)
    );

    // Sibling field beside $ref rejected.
    let sibling_ref = br#"{"a":{"$id":"1","v":1},"b":{"$ref":"1","extra":2}}"#;
    assert_eq!(
        normalize_newtonsoft_graph_to_value(sibling_ref, &policy, Limits::default()),
        Err(WolverineError::Malformed)
    );

    // Direct self-cycle rejected as non-projectable.
    let self_cycle = br#"{"$id":"1","self":{"$ref":"1"}}"#;
    assert_eq!(
        normalize_newtonsoft_graph_to_value(self_cycle, &policy, Limits::default()),
        Err(WolverineError::Projection)
    );

    // Mutual 2-cycle rejected as non-projectable.
    let mutual_cycle = br#"{"$id":"1","b":{"$id":"2","a":{"$ref":"1"}}}"#;
    assert_eq!(
        normalize_newtonsoft_graph_to_value(mutual_cycle, &policy, Limits::default()),
        Err(WolverineError::Projection)
    );

    // Tight node expansion bound catches DAG amplification.
    let tight_policy = NewtonsoftGraphPolicy::new().with_limits(16, 4, 16).unwrap();
    let amp = br#"{"a":{"$id":"1","x":1,"y":2},"b":{"$ref":"1"},"c":{"$ref":"1"}}"#;
    assert_eq!(
        normalize_newtonsoft_graph_to_value(amp, &tight_policy, Limits::default()),
        Err(WolverineError::Limits)
    );
}

#[test]
fn memorypack_1_21_3_matches_all_live_dotnet10_request_and_reply_golden_vectors() {
    use raddle_serialization::BodyCodec;
    use raddle_serialization::wolverine::memorypack::{
        MEMORYPACK_NULL_OBJECT, MemoryPackCodec, MemoryPackDecode, MemoryPackEncode,
        MemoryPackLimits, MemoryPackReader, MemoryPackWriter, decode_nullable_string_and_bool,
        decode_single_nullable_string, encode_nullable_string_and_bool,
        encode_single_nullable_string,
    };

    fn from_hex(hex: &str) -> Vec<u8> {
        hex.as_bytes()
            .chunks_exact(2)
            .map(|pair| {
                let s = std::str::from_utf8(pair).unwrap();
                u8::from_str_radix(s, 16).unwrap()
            })
            .collect()
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    struct MpNameMessage {
        name: Option<String>,
    }

    impl MemoryPackEncode for MpNameMessage {
        fn encode_memorypack(&self, writer: &mut MemoryPackWriter) -> Result<(), WolverineError> {
            writer.write_object_header(1)?;
            writer.write_string(self.name.as_deref())
        }
    }

    impl MemoryPackDecode for MpNameMessage {
        fn decode_memorypack(reader: &mut MemoryPackReader<'_>) -> Result<Self, WolverineError> {
            reader.expect_object_header(1)?;
            Ok(Self {
                name: reader.read_string()?,
            })
        }
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    struct MpNameReply {
        name: Option<String>,
        accepted: bool,
    }

    impl MemoryPackEncode for MpNameReply {
        fn encode_memorypack(&self, writer: &mut MemoryPackWriter) -> Result<(), WolverineError> {
            writer.write_object_header(2)?;
            writer.write_string(self.name.as_deref())?;
            writer.write_bool(self.accepted)
        }
    }

    impl MemoryPackDecode for MpNameReply {
        fn decode_memorypack(reader: &mut MemoryPackReader<'_>) -> Result<Self, WolverineError> {
            reader.expect_object_header(2)?;
            let name = reader.read_string()?;
            let accepted = reader.read_bool()?;
            Ok(Self { name, accepted })
        }
    }

    // Exact live .NET 10 (SDK 10.0.114, MemoryPack 1.21.3, MemoryPackSerializerOptions.Default)
    // request vectors from Wave P2-B capture (SHA-256 1649a258...).
    let request_vectors: [(&str, Option<&str>, &str); 4] = [
        (
            "non_ascii_emoji",
            Some("München \u{1f310}"),
            "01f2ffffff0a0000004dc3bc6e6368656e20f09f8c90",
        ),
        ("empty_string", Some(""), "0100000000"),
        ("null_value", None, "01ffffffff"),
        (
            "ascii_sensor",
            Some("sensor-7"),
            "01f7ffffff0800000073656e736f722d37",
        ),
    ];

    let mp_limits = MemoryPackLimits::from_wolverine_limits(WolverineLimits::default());
    let req_codec = MemoryPackCodec::<MpNameMessage>::new();
    assert_eq!(req_codec.content_type(), "binary/memorypack");

    for (label, value, expected_hex) in request_vectors {
        let expected = from_hex(expected_hex);
        let encoded = encode_single_nullable_string(value, mp_limits).unwrap();
        assert_eq!(encoded, expected, "request encode mismatch for {label}");

        let decoded = decode_single_nullable_string(&expected, mp_limits).unwrap();
        assert_eq!(
            decoded.as_deref(),
            value,
            "request decode mismatch for {label}"
        );

        let msg = MpNameMessage {
            name: value.map(str::to_owned),
        };
        let codec_bytes = req_codec.encode(&msg, Limits::default()).unwrap();
        assert_eq!(
            codec_bytes, expected,
            "BodyCodec encode mismatch for {label}"
        );
        let codec_decoded = req_codec.decode(&expected, Limits::default()).unwrap();
        assert_eq!(codec_decoded, msg, "BodyCodec decode mismatch for {label}");
    }

    // Exact live .NET 10 MemoryPack 1.21.3 MemoryPackNameReply vectors (accepted: true & false).
    let reply_vectors: [(&str, Option<&str>, bool, &str); 8] = [
        (
            "non_ascii_emoji_accepted",
            Some("München \u{1f310}"),
            true,
            "02f2ffffff0a0000004dc3bc6e6368656e20f09f8c9001",
        ),
        (
            "non_ascii_emoji_rejected",
            Some("München \u{1f310}"),
            false,
            "02f2ffffff0a0000004dc3bc6e6368656e20f09f8c9000",
        ),
        ("empty_string_accepted", Some(""), true, "020000000001"),
        ("empty_string_rejected", Some(""), false, "020000000000"),
        ("null_value_accepted", None, true, "02ffffffff01"),
        ("null_value_rejected", None, false, "02ffffffff00"),
        (
            "ascii_sensor_accepted",
            Some("sensor-7"),
            true,
            "02f7ffffff0800000073656e736f722d3701",
        ),
        (
            "ascii_sensor_rejected",
            Some("sensor-7"),
            false,
            "02f7ffffff0800000073656e736f722d3700",
        ),
    ];

    let reply_codec = MemoryPackCodec::<MpNameReply>::new();
    for (label, name, accepted, expected_hex) in reply_vectors {
        let expected = from_hex(expected_hex);
        let encoded = encode_nullable_string_and_bool(name, accepted, mp_limits).unwrap();
        assert_eq!(encoded, expected, "reply encode mismatch for {label}");

        let decoded = decode_nullable_string_and_bool(&expected, mp_limits).unwrap();
        assert_eq!(
            (decoded.0.as_deref(), decoded.1),
            (name, accepted),
            "reply decode mismatch for {label}"
        );

        let reply = MpNameReply {
            name: name.map(str::to_owned),
            accepted,
        };
        let codec_bytes = reply_codec.encode(&reply, Limits::default()).unwrap();
        assert_eq!(
            codec_bytes, expected,
            "reply BodyCodec encode mismatch for {label}"
        );
        let codec_decoded = reply_codec.decode(&expected, Limits::default()).unwrap();
        assert_eq!(
            codec_decoded, reply,
            "reply BodyCodec decode mismatch for {label}"
        );
    }

    // UTF-16LE decode interoperability (StringEncoding.Utf16, positive header = code unit count).
    let utf16_sample = "München \u{1f310}";
    let utf16_units: Vec<u16> = utf16_sample.encode_utf16().collect();
    let mut utf16_frame = vec![1u8];
    utf16_frame.extend_from_slice(&(utf16_units.len() as i32).to_le_bytes());
    for unit in utf16_units {
        utf16_frame.extend_from_slice(&unit.to_le_bytes());
    }
    assert_eq!(
        decode_single_nullable_string(&utf16_frame, mp_limits).unwrap(),
        Some(utf16_sample.to_owned())
    );

    // Fixed-width integer endianness + NullObject header.
    let mut num_writer =
        MemoryPackWriter::with_wolverine_limits(WolverineLimits::default()).unwrap();
    num_writer.write_object_header(4).unwrap();
    num_writer.write_i32(-42).unwrap();
    num_writer.write_u32(0x1122_3344).unwrap();
    num_writer.write_i64(-0x0102_0304_0506_0708).unwrap();
    num_writer.write_u64(0x8877_6655_4433_2211).unwrap();
    let num_bytes = num_writer.into_bytes();
    let mut num_reader =
        MemoryPackReader::with_wolverine_limits(&num_bytes, WolverineLimits::default()).unwrap();
    num_reader.expect_object_header(4).unwrap();
    assert_eq!(num_reader.read_i32().unwrap(), -42);
    assert_eq!(num_reader.read_u32().unwrap(), 0x1122_3344);
    assert_eq!(num_reader.read_i64().unwrap(), -0x0102_0304_0506_0708);
    assert_eq!(num_reader.read_u64().unwrap(), 0x8877_6655_4433_2211);
    num_reader.finish().unwrap();

    let mut null_obj_reader = MemoryPackReader::new(&[MEMORYPACK_NULL_OBJECT], mp_limits).unwrap();
    assert_eq!(null_obj_reader.read_object_header().unwrap(), None);
    null_obj_reader.finish().unwrap();

    // Negative & bounds controls: empty, trailing byte, truncated UTF-8, invalid UTF-8,
    // mismatched UTF-16 length, unpaired UTF-16 surrogate, non-boolean byte, string/frame limits.
    assert_eq!(
        decode_single_nullable_string(&[], mp_limits),
        Err(WolverineError::Malformed)
    );
    assert_eq!(
        decode_single_nullable_string(&from_hex("0100000000ff"), mp_limits),
        Err(WolverineError::Malformed)
    );
    assert_eq!(
        decode_single_nullable_string(&from_hex("01f7ffffff080000007365"), mp_limits),
        Err(WolverineError::Malformed)
    );
    // Invalid UTF-8 bytes (0xff 0xfe) with utf8_len = 2 (~2 = -3 = fdffffff), utf16_len = 2.
    assert_eq!(
        decode_single_nullable_string(&from_hex("01fdffffff02000000fffe"), mp_limits),
        Err(WolverineError::Malformed)
    );
    // Mismatched declared UTF-16 code unit count (9 instead of 10 for "München 🌐").
    assert_eq!(
        decode_single_nullable_string(
            &from_hex("01f2ffffff090000004dc3bc6e6368656e20f09f8c90"),
            mp_limits
        ),
        Err(WolverineError::Malformed)
    );
    // Unpaired UTF-16 high surrogate (0xd800).
    assert_eq!(
        decode_single_nullable_string(&from_hex("010100000000d8"), mp_limits),
        Err(WolverineError::Malformed)
    );
    // Invalid bool byte (0x02 instead of 0x00/0x01).
    assert_eq!(
        decode_nullable_string_and_bool(&from_hex("020000000002"), mp_limits),
        Err(WolverineError::Malformed)
    );
    // Tight string bound enforced before reading payload.
    let tiny = MemoryPackLimits {
        max_bytes: 32,
        max_string_bytes: 4,
        max_members: 4,
    };
    assert_eq!(
        encode_single_nullable_string(Some("sensor-7"), tiny),
        Err(WolverineError::Limits)
    );
    assert_eq!(
        decode_single_nullable_string(&from_hex("01f7ffffff0800000073656e736f722d37"), tiny),
        Err(WolverineError::Limits)
    );
}
