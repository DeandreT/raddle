//! Offline unit tests for the opt-in Amazon SNS Wolverine V6.62.0 wire adapter.
#![cfg(feature = "wolverine-interop")]

use std::collections::BTreeMap;
use std::sync::Arc;

use raddle::wire::{Envelope, WireMessage};
use raddle_serialization::wolverine::{
    ReplyUriAllowlist, WolverineAliasRegistry, WolverineDecoded, WolverineEndpointBinding,
    WolverineError, WolverineLimits, WolverineMetadata,
};
use raddle_serialization::{EndpointCodecs, Limits, Registry};
use raddle_sns::wolverine::{
    WolverineSnsCodec, WolverineSnsEnvelopeMapper, WolverineSnsPeer, raw_json_mapper,
};
use raddle_sns::{Attribute, EnvelopeMapper, Error, Message, Topic};
use serde::{Deserialize, Serialize};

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

fn codec() -> WolverineSnsCodec {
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

    let binding = WolverineEndpointBinding::new(
        Arc::new(aliases),
        codecs,
        WolverineLimits::default(),
        Arc::new(ReplyUriAllowlist::new()),
    );
    match binding {
        Ok(b) => WolverineSnsCodec::new(Arc::new(b)),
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
        Ok(e) => e,
        Err(err) => panic!("envelope construction failed: {err}"),
    }
}

#[test]
fn one_way_sns_refuses_each_native_rpc_marker() -> Result<(), Box<dyn std::error::Error>> {
    let mapper = WolverineSnsEnvelopeMapper::new(codec());
    let env = sample_envelope();
    mapper.encode(&env)?;
    for key in [
        "raddle-reply-to",
        "raddle-request-token",
        "raddle-reply-mode",
    ] {
        let marked = env.clone().with_header(key.into(), "rpc".into())?;
        assert_eq!(mapper.encode(&marked).err(), Some(Error::Rejected));
    }
    Ok(())
}

#[test]
fn sns_keeps_configured_correlation_and_projects_native_parent()
-> Result<(), Box<dyn std::error::Error>> {
    let codec = codec();
    let mapper =
        WolverineSnsEnvelopeMapper::new(codec.clone()).with_default_metadata(WolverineMetadata {
            correlation_id: Some("explicit-sns".into()),
            ..Default::default()
        });
    let parent = uuid::Uuid::new_v4();
    let env = sample_envelope().correlated(uuid::Uuid::new_v4(), parent)?;
    let msg = mapper.encode(&env)?;
    let (_, WolverineDecoded::Message(decoded)) =
        codec.decode_delivery(&msg, None, None, None, None)?
    else {
        panic!("missing SNS application message")
    };
    assert_eq!(
        decoded.metadata.correlation_id.as_deref(),
        Some("explicit-sns")
    );
    assert_eq!(decoded.metadata.parent_id, Some(parent.to_string()));
    Ok(())
}

#[test]
fn sns_base64_binary_round_trip_raw_and_wrapped_delivery() {
    let codec = codec();
    let env = sample_envelope();
    let meta = WolverineMetadata {
        correlation_id: Some("corr-sns-42".to_owned()),
        ..WolverineMetadata::default()
    };

    let msg = match codec.encode_envelope(&env, &meta, None) {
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

    // 1. RawMessageDelivery = true
    let (raw_notif, raw_decoded) =
        match codec.decode_delivery(&msg, None, None, Some("sqs-1"), None) {
            Ok(res) => res,
            Err(err) => panic!("raw delivery decode failed: {err}"),
        };
    assert_eq!(raw_notif, None);
    match raw_decoded {
        WolverineDecoded::Message(m) => {
            assert_eq!(m.envelope.id(), env.id());
            assert_eq!(m.metadata.correlation_id.as_deref(), Some("corr-sns-42"));
        }
        other => panic!("expected message, got {other:?}"),
    }

    // 2. Wrapped SNS JSON notification (RawMessageDelivery = false)
    let topic_arn = "arn:aws:sns:us-east-1:000000000000:interop-events.fifo";
    let wrapped = Message {
        body: serde_json::json!({
            "Type": "Notification",
            "MessageId": "sns-id-77",
            "TopicArn": topic_arn,
            "Timestamp": "2026-12-09T18:10:00Z",
            "Message": msg.body,
        })
        .to_string(),
        attributes: BTreeMap::new(),
    };
    let (notif, decoded) =
        match codec.decode_delivery(&wrapped, Some(topic_arn), None, Some("sqs-2"), None) {
            Ok(res) => res,
            Err(err) => panic!("wrapped delivery decode failed: {err}"),
        };
    assert_eq!(
        notif.as_ref().map(|n| n.topic_arn.as_str()),
        Some(topic_arn)
    );
    assert!(matches!(decoded, WolverineDecoded::Message(m) if m.envelope.id() == env.id()));

    // 3. Mismatched expected TopicArn refused
    let mismatch = codec.decode_delivery(
        &wrapped,
        Some("arn:aws:sns:us-east-1:000000000000:wrong-topic.fifo"),
        None,
        Some("sqs-2"),
        None,
    );
    assert_eq!(mismatch.err(), Some(WolverineError::Unsupported));
}

#[test]
fn sns_route_builders_uri_parsing_and_raw_json_parity() {
    let codec = codec();
    let peer = WolverineSnsPeer::new(codec.clone());

    assert_eq!(
        WolverineSnsCodec::parse_topic_uri("sns://interop-events.fifo"),
        Ok("interop-events.fifo".to_owned())
    );
    assert_eq!(
        WolverineSnsCodec::parse_topic_uri("sqs://wrong-scheme"),
        Err(WolverineError::Unsupported)
    );

    let std_topic = match Topic::from_arn("arn:aws:sns:us-east-1:000000000000:interop-std") {
        Ok(t) => t,
        Err(err) => panic!("standard topic arn failed: {err}"),
    };
    let fifo_topic = match Topic::from_arn("arn:aws:sns:us-east-1:000000000000:interop-ord.fifo") {
        Ok(t) => t,
        Err(err) => panic!("fifo topic arn failed: {err}"),
    };

    assert!(
        peer.standard_route(std_topic.clone(), WolverineMetadata::default())
            .is_ok()
    );
    assert_eq!(
        peer.standard_route(fifo_topic.clone(), WolverineMetadata::default())
            .err(),
        Some(Error::Configuration)
    );
    assert!(
        peer.fifo_route(fifo_topic.clone(), WolverineMetadata::default(), true)
            .is_ok()
    );
    assert_eq!(
        peer.fifo_route(std_topic, WolverineMetadata::default(), false)
            .err(),
        Some(Error::Configuration)
    );

    // EnvelopeMapper adapter + RawJsonSnsEnvelopeMapper parity
    let mapper = WolverineSnsEnvelopeMapper::new(codec);
    let env = sample_envelope();
    assert!(mapper.encode(&env).is_ok());

    let raw = match raw_json_mapper::<PutReading>() {
        Ok(m) => m,
        Err(err) => panic!("raw_json_mapper failed: {err}"),
    };
    let raw_msg = match raw.encode(&env) {
        Ok(m) => m,
        Err(err) => panic!("raw encode failed: {err}"),
    };
    assert!(raw_msg.attributes.is_empty());
}
