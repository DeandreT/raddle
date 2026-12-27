//! Offline unit tests for the opt-in Amazon SQS Wolverine V6.62.0 wire adapter.
#![cfg(feature = "wolverine-interop")]

use std::collections::BTreeMap;
use std::sync::Arc;

use chrono::Utc;
use raddle::grouping::{Dispatch, GroupId};
use raddle::wire::{Envelope, EnvelopeLimits, WireMessage};
use raddle_serialization::wolverine::identity::{SqsIdentityKind, sqs_message_identity};
use raddle_serialization::wolverine::{
    ReplyUriAllowlist, ReplyUriPrefix, WolverineAliasRegistry, WolverineControlKind,
    WolverineDecoded, WolverineEndpointBinding, WolverineError, WolverineLimits, WolverineMetadata,
};
use raddle_serialization::{EndpointCodecs, Limits, Registry};
use raddle_sqs::wolverine::{
    MAX_STANDARD_DELAY_SECONDS, WolverineSqsCodec, WolverineSqsEnvelopeMapper,
    WolverineSqsIdentityScope, raw_json_mapper, unwrap_sns_notification,
    validate_standard_outbound_delay,
};
use raddle_sqs::{Attribute, Canonical, EnvelopeMapper, Error, Inbound, Message, Queue, Schedule};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PutReading {
    sensor_id: String,
    value: i32,
    note: String,
}

impl WireMessage for PutReading {
    const NAME: &'static str = "interop.put-reading";
    const VERSION: u32 = 1;
}

fn codec() -> WolverineSqsCodec {
    codec_with_headers(&[])
}

fn codec_with_headers(headers: &[&str]) -> WolverineSqsCodec {
    let mut registry = Registry::default();
    let added = registry.json::<PutReading>();
    assert!(added.is_ok());
    let codecs = match EndpointCodecs::new(Arc::new(registry), Limits::default()) {
        Ok(c) => Arc::new(c),
        Err(err) => panic!("codecs construction failed: {err}"),
    };

    let mut aliases = WolverineAliasRegistry::default();
    let registered = aliases.register_exact::<PutReading>("interop.put-reading.V1");
    assert!(registered.is_ok());

    let mut allowlist = ReplyUriAllowlist::new();
    let allowed = allowlist.allow_prefix(ReplyUriPrefix::SqsQueue {
        prefix: "wolverine-reply-".to_owned(),
    });
    assert!(allowed.is_ok());

    let binding = WolverineEndpointBinding::new(
        Arc::new(aliases),
        codecs,
        WolverineLimits::default(),
        Arc::new(allowlist),
    )
    .map(|b| b.with_foreign_dispatch(true));
    match binding {
        Ok(mut b) => {
            for key in headers {
                b = b
                    .with_allowlisted_native_header(key)
                    .unwrap_or_else(|e| panic!("{e}"));
            }
            WolverineSqsCodec::new(Arc::new(b))
        }
        Err(err) => panic!("binding construction failed: {err}"),
    }
}

#[test]
fn one_way_sqs_refuses_each_native_rpc_marker_before_filtering()
-> Result<(), Box<dyn std::error::Error>> {
    let keys = [
        "raddle-reply-to",
        "raddle-request-token",
        "raddle-reply-mode",
    ];
    let env = sample_envelope(None);
    for codec in [codec(), codec_with_headers(&keys)] {
        let mapper = WolverineSqsEnvelopeMapper::new(codec);
        mapper.encode(&env)?;
        for key in keys {
            let marked = env.clone().with_header(key.into(), String::new())?;
            assert_eq!(mapper.encode(&marked).err(), Some(Error::Rejected));
        }
    }
    Ok(())
}

fn sample_envelope(group: Option<&str>) -> Envelope {
    let reading = PutReading {
        sensor_id: "sensor-7".to_owned(),
        value: 42,
        note: "München 🌐".to_owned(),
    };
    let env = match Envelope::encode(&reading) {
        Ok(e) => e,
        Err(err) => panic!("envelope construction failed: {err}"),
    };
    if let Some(g) = group {
        match env.with_dispatch(Dispatch::resolved(Some(GroupId::new(g)), None)) {
            Ok(dispatched) => dispatched,
            Err(err) => panic!("dispatch attachment failed: {err}"),
        }
    } else {
        env
    }
}

#[test]
fn sqs_metadata_falls_back_per_field_only_to_native_ids() -> Result<(), Box<dyn std::error::Error>>
{
    let codec = codec();
    let bare = sample_envelope(None)
        .with_header("correlation-id".into(), "ignored".into())?
        .with_header("parent-id".into(), "ignored".into())?;
    let mapped = WolverineSqsEnvelopeMapper::new(codec.clone()).encode(&bare)?;
    assert_eq!(
        mapped.body,
        codec
            .encode_envelope(&bare, &WolverineMetadata::default(), None)?
            .body
    );
    let WolverineDecoded::Message(absent) = codec.decode_message(&mapped, None, None)? else {
        panic!("missing uncorrelated message")
    };
    assert_eq!(
        (absent.metadata.correlation_id, absent.metadata.parent_id),
        (None, None)
    );
    let correlation = Uuid::new_v4();
    let parent = Uuid::new_v4();
    let env = bare.correlated(correlation, parent)?;
    for corr in [None, Some("configured-correlation")] {
        for cause in [None, Some("configured-parent")] {
            let mapper = WolverineSqsEnvelopeMapper::new(codec.clone()).with_default_metadata(
                WolverineMetadata {
                    correlation_id: corr.map(str::to_owned),
                    parent_id: cause.map(str::to_owned),
                    ..Default::default()
                },
            );
            let msg = mapper.encode(&env)?;
            assert_eq!(msg.attributes.len(), 1);
            let WolverineDecoded::Message(decoded) = codec.decode_message(&msg, None, None)? else {
                panic!("missing correlated message")
            };
            assert_eq!(decoded.envelope.id(), env.id());
            assert_eq!(
                decoded.metadata.correlation_id,
                Some(
                    corr.map(str::to_owned)
                        .unwrap_or_else(|| correlation.to_string())
                )
            );
            assert_eq!(
                decoded.metadata.parent_id,
                Some(
                    cause
                        .map(str::to_owned)
                        .unwrap_or_else(|| parent.to_string())
                )
            );
        }
    }
    Ok(())
}

#[test]
fn sqs_base64_binary_single_envelope_and_single_attribute_round_trip() {
    let codec = codec();
    let envelope = sample_envelope(Some("fifo-group-1"));
    let meta = WolverineMetadata {
        correlation_id: Some("corr-sqs-7".to_owned()),
        reply_uri: Some("sqs://wolverine-reply-node1.fifo".to_owned()),
        deduplication_id: Some("dedup-7".to_owned()),
        ..WolverineMetadata::default()
    };

    let msg = match codec.encode_envelope(&envelope, &meta, None) {
        Ok(m) => m,
        Err(err) => panic!("encode_envelope failed: {err}"),
    };
    assert_eq!(msg.attributes.len(), 1);
    assert_eq!(
        msg.attributes
            .get("wolverine-protocol-version")
            .and_then(Attribute::text),
        Some("1.0")
    );
    assert_eq!(
        msg.attributes
            .get("wolverine-protocol-version")
            .map(Attribute::data_type),
        Some("String")
    );
    assert!(msg.size().is_ok());

    // Even when all SQS attributes are dropped on receive (DefaultSqsEnvelopeMapper ignores them),
    // the Base64 binary body decodes completely.
    let stripped = Message {
        body: msg.body.clone(),
        attributes: BTreeMap::new(),
    };
    match codec.decode_message(&stripped, None, None) {
        Ok(WolverineDecoded::Message(decoded)) => {
            assert_eq!(decoded.envelope.id(), envelope.id());
            assert_eq!(
                decoded.metadata.correlation_id.as_deref(),
                Some("corr-sqs-7")
            );
            assert_eq!(decoded.metadata.group_id.as_deref(), Some("fifo-group-1"));
            assert_eq!(
                codec
                    .validate_reply_queue(&decoded.metadata)
                    .map(|q| q.as_str().to_owned()),
                Ok("wolverine-reply-node1.fifo".to_owned())
            );
        }
        other => panic!("expected message, got {other:?}"),
    }

    // EnvelopeMapper trait adapter round-trips cleanly.
    let mapper = WolverineSqsEnvelopeMapper::new(codec.clone()).with_default_metadata(meta);
    let mapped = match mapper.encode(&envelope) {
        Ok(m) => m,
        Err(err) => panic!("mapper encode failed: {err}"),
    };
    let inbound = Inbound {
        id: Uuid::new_v4(),
        created_at: Utc::now(),
        topic: None,
    };
    let decoded_env = mapper.decode(&mapped, inbound, EnvelopeLimits::default());
    assert_eq!(decoded_env.ok().map(|e| e.id()), Some(envelope.id()));
}

#[test]
fn sqs_rejects_raddle_canonical_and_truncated_base64_and_unallowlisted_reply() {
    let codec = codec();
    let env = sample_envelope(None);
    let canonical_msg = match Canonical.encode(&env) {
        Ok(m) => m,
        Err(err) => panic!("canonical encode failed: {err}"),
    };
    assert_eq!(
        codec.decode_message(&canonical_msg, None, None).err(),
        Some(WolverineError::Malformed)
    );

    let bad_b64 = Message {
        body: "!!!not-base64!!!".to_owned(),
        attributes: BTreeMap::new(),
    };
    assert_eq!(
        codec.decode_message(&bad_b64, None, None).err(),
        Some(WolverineError::Malformed)
    );

    // Truncated valid Base64 (only 4 bytes) is rejected.
    let truncated = Message {
        body: "AAAAAA==".to_owned(),
        attributes: BTreeMap::new(),
    };
    assert_eq!(
        codec.decode_message(&truncated, None, None).err(),
        Some(WolverineError::Malformed)
    );

    // Unallowlisted reply-uri is refused.
    let bad_reply = WolverineMetadata {
        reply_uri: Some("sqs://attacker-queue".to_owned()),
        ..WolverineMetadata::default()
    };
    assert_eq!(
        codec.validate_reply_queue(&bad_reply),
        Err(WolverineError::UnallowlistedReplyUri)
    );
}

#[test]
fn sqs_sns_wrapper_unwrapping_identity_precedence_and_raw_json() {
    let codec = codec();
    let env = sample_envelope(None);
    let inner = match codec.encode_envelope(&env, &WolverineMetadata::default(), None) {
        Ok(m) => m,
        Err(err) => panic!("encode failed: {err}"),
    };

    let topic_arn = "arn:aws:sns:us-east-1:000000000000:interop-readings";
    let wrapped_json = serde_json::json!({
        "Type": "Notification",
        "MessageId": "sns-msg-99",
        "TopicArn": topic_arn,
        "Timestamp": "2026-12-09T18:00:00Z",
        "Message": inner.body,
        "MessageAttributes": {
            "ignored": { "Type": "String", "Value": "not-parsed" }
        }
    })
    .to_string();
    let wrapped_msg = Message {
        body: wrapped_json,
        attributes: BTreeMap::new(),
    };

    let scope = WolverineSqsIdentityScope {
        broker: "http://127.0.0.1:4566".to_owned(),
        tenant_id: Some("tenant-a".to_owned()),
        queue_name: "interop-readings-q".to_owned(),
    };
    let expected_sns_id = sqs_message_identity(
        &scope.broker,
        scope.tenant_id.as_deref(),
        &scope.queue_name,
        SqsIdentityKind::Sns,
        Some("sns-msg-99"),
    );
    assert_eq!(
        scope.derive_identity(Some("sns-msg-99"), Some("frag-1"), Some("sqs-1")),
        expected_sns_id
    );
    let expected_frag_id = sqs_message_identity(
        &scope.broker,
        scope.tenant_id.as_deref(),
        &scope.queue_name,
        SqsIdentityKind::Fragments,
        Some("frag-1"),
    );
    assert_eq!(
        scope.derive_identity(None, Some("frag-1"), Some("sqs-1")),
        expected_frag_id
    );

    // Matching TopicArn unwraps cleanly.
    let (notif, decoded) = match codec.decode_sns_delivery(
        &wrapped_msg,
        Some(topic_arn),
        Some(&scope),
        Some("sqs-1"),
        None,
    ) {
        Ok(res) => res,
        Err(err) => panic!("wrapped decode failed: {err}"),
    };
    assert_eq!(
        notif.as_ref().map(|n| n.message_id.as_str()),
        Some("sns-msg-99")
    );
    assert!(matches!(decoded, WolverineDecoded::Message(m) if m.envelope.id() == env.id()));

    // Wrong TopicArn is rejected cleanly.
    let wrong_topic = unwrap_sns_notification(
        &wrapped_msg,
        Some("arn:aws:sns:us-east-1:000000000000:other-topic"),
    );
    assert_eq!(wrong_topic.err(), Some(WolverineError::Unsupported));

    // Raw delivery (no SNS wrapper) falls back cleanly when expected_topic_arn is None.
    let (raw_notif, raw_decoded) =
        match codec.decode_sns_delivery(&inner, None, Some(&scope), Some("sqs-2"), None) {
            Ok(res) => res,
            Err(err) => panic!("raw decode failed: {err}"),
        };
    assert_eq!(raw_notif, None);
    assert!(matches!(raw_decoded, WolverineDecoded::Message(m) if m.envelope.id() == env.id()));

    // RawJsonSqsEnvelopeMapper parity emits zero attributes.
    let raw_mapper = match raw_json_mapper::<PutReading>() {
        Ok(m) => m,
        Err(err) => panic!("raw_json_mapper failed: {err}"),
    };
    let raw_msg = match raw_mapper.encode(&env) {
        Ok(m) => m,
        Err(err) => panic!("raw encode failed: {err}"),
    };
    assert!(raw_msg.attributes.is_empty());

    // Wolverine ping binary envelope decodes as Control::Ping.
    let ping_meta = WolverineMetadata {
        id: Some(Uuid::new_v4()),
        message_type: Some("ping".to_owned()),
        ..WolverineMetadata::default()
    };
    let ping_raw = match ping_meta.to_raw_binary_envelope(Utc::now(), Vec::new()) {
        Ok(r) => r,
        Err(err) => panic!("ping raw failed: {err}"),
    };
    let ping_bytes = match raddle_serialization::wolverine::binary::encode_single(
        &ping_raw,
        WolverineLimits::default().binary,
    ) {
        Ok(b) => b,
        Err(err) => panic!("ping encode failed: {err}"),
    };
    let ping_msg = Message {
        body: base64::Engine::encode(&base64::engine::general_purpose::STANDARD, ping_bytes),
        attributes: BTreeMap::new(),
    };
    assert!(matches!(
        codec.decode_message(&ping_msg, None, None),
        Ok(WolverineDecoded::Control {
            kind: WolverineControlKind::Ping,
            ..
        })
    ));
}

#[test]
fn sqs_standard_outbound_delay_boundary_enforced() {
    let standard = match Queue::from_url("http://127.0.0.1:4566/000000000000/interop-std") {
        Ok(q) => q,
        Err(err) => panic!("standard queue url failed: {err}"),
    };
    let fifo = match Queue::from_url("http://127.0.0.1:4566/000000000000/interop-ord.fifo") {
        Ok(q) => q,
        Err(err) => panic!("fifo queue url failed: {err}"),
    };

    assert_eq!(
        validate_standard_outbound_delay(&standard, 0),
        Ok(Schedule::Immediate)
    );
    assert_eq!(
        validate_standard_outbound_delay(&standard, 6),
        Ok(Schedule::Native(6))
    );
    assert_eq!(
        validate_standard_outbound_delay(&standard, MAX_STANDARD_DELAY_SECONDS),
        Ok(Schedule::Native(900))
    );
    assert_eq!(
        validate_standard_outbound_delay(&standard, 901),
        Err(Error::Rejected)
    );
    assert_eq!(
        validate_standard_outbound_delay(&fifo, 0),
        Ok(Schedule::Immediate)
    );
    assert_eq!(
        validate_standard_outbound_delay(&fifo, 6),
        Err(Error::Rejected)
    );
}
