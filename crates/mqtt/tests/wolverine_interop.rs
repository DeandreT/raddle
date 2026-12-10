//! Offline unit tests for the opt-in MQTT 5 Wolverine V6.62.0 wire adapter.
#![cfg(feature = "wolverine-interop")]

use std::sync::Arc;

use chrono::{TimeZone, Utc};
use raddle::wire::{Envelope, WireMessage};
use raddle_mqtt::wolverine::{
    MQTT_INTRINSIC_MEDIA, WolverineMqttCodec, strip_shared_subscription_prefix,
};
use raddle_serialization::wolverine::{
    ReplyUriAllowlist, ReplyUriPrefix, WolverineAliasRegistry, WolverineControlKind,
    WolverineDecoded, WolverineEndpointBinding, WolverineError, WolverineLimits, WolverineMetadata,
};
use raddle_serialization::{EndpointCodecs, Limits, Registry};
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

fn codec() -> WolverineMqttCodec {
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
    let allowed = allowlist.allow_prefix(ReplyUriPrefix::MqttTopic {
        protocol: "mqtt".to_owned(),
        prefix: "wolverine/response/".to_owned(),
    });
    assert!(allowed.is_ok());

    let binding = WolverineEndpointBinding::new(
        Arc::new(aliases),
        codecs,
        WolverineLimits::default(),
        Arc::new(allowlist),
    );
    match binding {
        Ok(b) => WolverineMqttCodec::new(Arc::new(b)),
        Err(err) => panic!("binding construction failed: {err}"),
    }
}

fn sample_envelope() -> Envelope {
    let reading = PutReading {
        sensor_id: "sensor-7".to_owned(),
        value: 42,
        note: "München 🌐".to_owned(),
    };
    match Envelope::encode(&reading) {
        Ok(env) => env,
        Err(err) => panic!("envelope construction failed: {err}"),
    }
}

#[test]
fn mqtt_round_trip_preserves_capitalized_booleans_and_omits_non_mqtt_keys() {
    let codec = codec();
    let envelope = sample_envelope();
    let deliver_by = match Utc.with_ymd_and_hms(2026, 12, 10, 12, 30, 0).single() {
        Some(ts) => ts,
        None => panic!("valid UTC timestamp"),
    };
    let mut meta = WolverineMetadata {
        correlation_id: Some("free-form-corr-42".to_owned()),
        reply_uri: Some("mqtt://topic/wolverine/response/node-a".to_owned()),
        ack_requested: true,
        is_response: true,
        deliver_by: Some(deliver_by),
        group_id: Some("should-not-be-emitted".to_owned()),
        partition_key: Some("should-not-be-emitted".to_owned()),
        user_name: Some("should-not-be-emitted".to_owned()),
        causation_id: Some("should-not-be-emitted".to_owned()),
        ..WolverineMetadata::default()
    };
    meta.foreign_headers
        .insert("X-Custom".to_owned(), "val-1".to_owned());

    let frame = match codec.encode(&envelope, &meta, None, false) {
        Ok(frame) => frame,
        Err(err) => panic!("encode failed: {err}"),
    };
    assert_eq!(frame.content_type, "application/json");
    assert!(!frame.retain);

    let prop = |key: &str| {
        frame
            .user_properties
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
    };
    assert_eq!(prop("attempts"), Some("0"));
    assert_eq!(prop("message-type"), Some("interop.put-reading.V1"));
    assert_eq!(prop("id"), Some(envelope.id().to_string().as_str()));
    assert_eq!(prop("conversation-id"), Some(""));
    assert_eq!(prop("ack-requested"), Some("True"));
    assert_eq!(prop("is-response"), Some("True"));
    assert_eq!(prop("X-Custom"), Some("val-1"));

    for omitted in [
        "wolverine-protocol-version",
        "group-id",
        "partition-key",
        "time-to-send",
        "user-name",
        "causation-id",
    ] {
        assert_eq!(prop(omitted), None, "MQTT must omit {omitted}");
    }

    let decoded = codec.decode(
        Some(&frame.content_type),
        &frame.user_properties,
        &frame.payload,
        false,
        None,
    );
    match decoded {
        Ok(WolverineDecoded::Message(msg)) => {
            assert_eq!(msg.envelope.id(), envelope.id());
            assert_eq!(
                msg.metadata.correlation_id.as_deref(),
                Some("free-form-corr-42")
            );
            assert!(msg.metadata.ack_requested);
            assert!(msg.metadata.is_response);
            assert_eq!(msg.metadata.conversation_id, None);
            assert_eq!(
                msg.metadata
                    .foreign_headers
                    .get("X-Custom")
                    .map(String::as_str),
                Some("val-1")
            );
            let topic = codec.validate_reply_topic(&msg.metadata);
            assert_eq!(topic, Ok("wolverine/response/node-a".to_owned()));
        }
        other => panic!("expected decoded message, got {other:?}"),
    }
}

#[test]
fn mqtt_decode_accepts_invariant_culture_timestamp_and_duplicate_last_wins() {
    let codec = codec();
    let msg_id = Uuid::new_v4();
    let props = vec![
        ("id".to_owned(), Uuid::new_v4().to_string()),
        ("id".to_owned(), msg_id.to_string()),
        (
            "message-type".to_owned(),
            "interop.put-reading.V1".to_owned(),
        ),
        (
            "sent-at".to_owned(),
            "12/09/2026 18:45:00 +00:00".to_owned(),
        ),
        ("ack-requested".to_owned(), "True".to_owned()),
        ("attempts".to_owned(), "2".to_owned()),
    ];
    let payload = br#"{"sensorId":"s1","value":7,"note":"ok"}"#;

    let decoded = codec.decode(Some("application/json"), &props, payload, false, None);
    match decoded {
        Ok(WolverineDecoded::Message(msg)) => {
            assert_eq!(msg.envelope.id(), msg_id);
            assert_eq!(msg.metadata.attempts, 2);
            assert!(msg.metadata.ack_requested);
            let parsed = msg.envelope.decode::<PutReading>();
            assert_eq!(
                parsed.ok(),
                Some(PutReading {
                    sensor_id: "s1".to_owned(),
                    value: 7,
                    note: "ok".to_owned(),
                })
            );
        }
        other => panic!("expected decoded message, got {other:?}"),
    }
}

#[test]
fn mqtt_control_signals_and_negatives_are_distinguished() {
    let codec = codec();
    let id = Uuid::new_v4();
    let now = Utc::now();

    // 1. Zero-byte binary/intrinsic clear
    let clear = match codec.encode_intrinsic_clear(id, now, &WolverineMetadata::default()) {
        Ok(frame) => frame,
        Err(err) => panic!("clear encode failed: {err}"),
    };
    assert_eq!(clear.content_type, MQTT_INTRINSIC_MEDIA);
    assert!(clear.payload.is_empty());
    assert!(clear.retain);
    match codec.decode(
        Some(&clear.content_type),
        &clear.user_properties,
        &clear.payload,
        true,
        None,
    ) {
        Ok(WolverineDecoded::Control {
            kind: WolverineControlKind::MqttIntrinsicClear,
            metadata,
        }) => assert_eq!(metadata.id, Some(id)),
        other => panic!("expected MqttIntrinsicClear, got {other:?}"),
    }

    // 2. Empty retained clear even without binary/intrinsic content type
    match codec.decode(None, &[], &[], true, None) {
        Ok(WolverineDecoded::Control {
            kind: WolverineControlKind::MqttIntrinsicClear,
            ..
        }) => {}
        other => panic!("expected retained clear control, got {other:?}"),
    }

    // 3. Ping control message
    let ping_props = vec![
        ("id".to_owned(), Uuid::new_v4().to_string()),
        ("message-type".to_owned(), "wolverine-ping".to_owned()),
    ];
    match codec.decode(Some("application/json"), &ping_props, b"{}", false, None) {
        Ok(WolverineDecoded::Control {
            kind: WolverineControlKind::Ping,
            ..
        }) => {}
        other => panic!("expected Ping control, got {other:?}"),
    }

    // 4. Raddle native wrapped envelope media rejected
    let rejected_media = codec.decode(
        Some("application/vnd.raddle.envelope+json"),
        &[],
        b"{}",
        false,
        None,
    );
    assert_eq!(rejected_media.err(), Some(WolverineError::Unsupported));

    // 5. Unallowlisted reply-uri refused
    let bad_reply = WolverineMetadata {
        reply_uri: Some("mqtt://topic/attacker/response".to_owned()),
        ..WolverineMetadata::default()
    };
    assert_eq!(
        codec.validate_reply_topic(&bad_reply),
        Err(WolverineError::UnallowlistedReplyUri)
    );
}

#[test]
fn shared_subscription_prefix_parses_and_validates() {
    assert_eq!(
        strip_shared_subscription_prefix("$share/workers/sensors/+/readings").ok(),
        Some(Some(("workers", "sensors/+/readings")))
    );
    assert_eq!(
        strip_shared_subscription_prefix("sensors/+/readings").ok(),
        Some(None)
    );
    assert!(strip_shared_subscription_prefix("$share//sensors/a").is_err());
    assert!(strip_shared_subscription_prefix("$share/bad+group/sensors/a").is_err());
    assert!(strip_shared_subscription_prefix("$share/onlygroup").is_err());
}
