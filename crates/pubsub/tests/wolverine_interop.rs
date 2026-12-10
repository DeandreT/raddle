//! Offline unit tests for the opt-in Google Pub/Sub Wolverine V6.62.0 wire adapter.
#![cfg(feature = "wolverine-interop")]

use std::collections::BTreeMap;
use std::sync::Arc;

use chrono::Utc;
use raddle::grouping::{Dispatch, GroupId};
use raddle::wire::{Envelope, WireMessage};
use raddle_pubsub::Failure;
use raddle_pubsub::wolverine::{
    BATCHED_ATTRIBUTE, BATCHED_VALUE, DEFAULT_DEAD_LETTER_TOPIC, WolverinePubSubCodec,
};
use raddle_serialization::wolverine::identity::pubsub_message_identity;
use raddle_serialization::wolverine::{
    ReplyUriAllowlist, ReplyUriPrefix, WolverineAliasRegistry, WolverineDecoded,
    WolverineEndpointBinding, WolverineError, WolverineLimits, WolverineMetadata,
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

fn codec(allow_batched: bool) -> WolverinePubSubCodec {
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
    let allowed = allowlist.allow_prefix(ReplyUriPrefix::PubSubTopic {
        project: "interop-proj".to_owned(),
        topic_prefix: "replies-".to_owned(),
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
        Ok(b) => WolverinePubSubCodec::new(Arc::new(b)).with_allow_batched_decode(allow_batched),
        Err(err) => panic!("binding failed: {err}"),
    }
}

fn sample_envelope(group: Option<&str>) -> Envelope {
    let reading = PutReading {
        sensor_id: "sensor-7".to_owned(),
        value: 42,
        note: "München 🌐".to_owned(),
    };
    let env = match Envelope::encode(&reading) {
        Ok(e) => e,
        Err(err) => panic!("envelope creation failed: {err}"),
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
fn pubsub_shape1_single_round_trip_and_ordering_key_asymmetry() {
    let codec = codec(false);
    let envelope = sample_envelope(Some("device-group-9"));
    let meta = WolverineMetadata {
        correlation_id: Some("corr-ps-1".to_owned()),
        reply_uri: Some("pubsub://interop-proj/replies-alpha".to_owned()),
        deduplication_id: Some("dedup-1".to_owned()),
        ..WolverineMetadata::default()
    };

    let msg = match codec.encode_single(&envelope, &meta, None, None) {
        Ok(m) => m,
        Err(err) => panic!("encode_single failed: {err}"),
    };
    assert_eq!(msg.ordering_key, "device-group-9");
    assert_eq!(
        msg.attributes.get("group-id").map(String::as_str),
        Some("device-group-9")
    );
    assert_eq!(
        msg.attributes
            .get("wolverine-protocol-version")
            .map(String::as_str),
        Some("1.0")
    );
    assert_eq!(
        msg.attributes.get("message-type").map(String::as_str),
        Some("interop.put-reading.V1")
    );
    assert_eq!(msg.attributes.get(BATCHED_ATTRIBUTE), None);

    let sub = "projects/interop-proj/subscriptions/readings-sub";
    let decoded = match codec.decode(sub, "broker-msg-1", &msg.data, &msg.attributes, None) {
        Ok(items) => items,
        Err(err) => panic!("decode failed: {err}"),
    };
    assert_eq!(decoded.len(), 1);
    match &decoded[0] {
        WolverineDecoded::Message(env) => {
            assert_eq!(env.envelope.id(), envelope.id());
            assert_eq!(env.metadata.group_id.as_deref(), Some("device-group-9"));
            assert_eq!(
                env.envelope
                    .dispatch()
                    .and_then(|d| d.group())
                    .map(|g| g.as_str()),
                Some("device-group-9")
            );
            assert_eq!(
                codec.validate_reply_topic(&env.metadata),
                Ok(("interop-proj".to_owned(), "replies-alpha".to_owned()))
            );
        }
        other => panic!("expected message, got {other:?}"),
    }

    // OrderingKey alone must NEVER populate group_id when attributes["group-id"] is absent.
    let mut no_group_attrs = msg.attributes.clone();
    no_group_attrs.remove("group-id");
    let decoded_no_group = match codec.decode(sub, "broker-msg-2", &msg.data, &no_group_attrs, None)
    {
        Ok(items) => items,
        Err(err) => panic!("decode without group-id failed: {err}"),
    };
    match &decoded_no_group[0] {
        WolverineDecoded::Message(env) => {
            assert_eq!(env.metadata.group_id, None);
            assert_eq!(env.envelope.dispatch(), None);
        }
        other => panic!("expected message, got {other:?}"),
    }
}

#[test]
fn pubsub_shape2_batched_binary_is_gated_and_round_trips_when_enabled() {
    let strict_codec = codec(false);
    let batch_codec = codec(true);

    let e1 = sample_envelope(None);
    let e2 = sample_envelope(None);
    let m1 = WolverineMetadata {
        correlation_id: Some("b-1".to_owned()),
        ..WolverineMetadata::default()
    };
    let m2 = WolverineMetadata {
        correlation_id: Some("b-2".to_owned()),
        ..WolverineMetadata::default()
    };

    let batched =
        match batch_codec.encode_batch("interop-proj", "readings", &[(&e1, &m1), (&e2, &m2)]) {
            Ok(m) => m,
            Err(err) => panic!("encode_batch failed: {err}"),
        };
    assert!(batched.ordering_key.is_empty());
    assert_eq!(
        batched
            .attributes
            .get(BATCHED_ATTRIBUTE)
            .map(String::as_str),
        Some(BATCHED_VALUE)
    );
    assert_eq!(
        batched.attributes.get("destination").map(String::as_str),
        Some("pubsub://interop-proj/readings")
    );
    assert_eq!(batched.attributes.get("id"), None);

    let sub = "projects/interop-proj/subscriptions/readings-sub";
    let refused = strict_codec.decode(sub, "m-batch", &batched.data, &batched.attributes, None);
    assert_eq!(refused.err(), Some(WolverineError::Unsupported));

    let items = match batch_codec.decode(sub, "m-batch", &batched.data, &batched.attributes, None) {
        Ok(items) => items,
        Err(err) => panic!("batch decode failed: {err}"),
    };
    assert_eq!(items.len(), 2);
    match (&items[0], &items[1]) {
        (WolverineDecoded::Message(a), WolverineDecoded::Message(b)) => {
            assert_eq!(a.envelope.id(), e1.id());
            assert_eq!(a.metadata.correlation_id.as_deref(), Some("b-1"));
            assert_eq!(b.envelope.id(), e2.id());
            assert_eq!(b.metadata.correlation_id.as_deref(), Some("b-2"));
        }
        other => panic!("expected two decoded messages, got {other:?}"),
    }
}

#[test]
fn pubsub_fallback_identity_and_negatives_and_dlq_framing() {
    let codec = codec(false);
    let sub = "projects/interop-proj/subscriptions/readings-sub";

    // 1. Missing "id" attribute derives PubsubMessageIdentity (mixed-endian SHA-256).
    let now = Utc::now();
    let attrs = BTreeMap::from([
        (
            "message-type".to_owned(),
            "interop.put-reading.V1".to_owned(),
        ),
        ("content-type".to_owned(), "application/json".to_owned()),
        ("wolverine-protocol-version".to_owned(), "1.0".to_owned()),
    ]);
    let data = br#"{"sensorId":"s2","value":9,"note":"fallback"}"#;
    let decoded = match codec.decode(sub, "987654321", data, &attrs, Some(now)) {
        Ok(items) => items,
        Err(err) => panic!("fallback decode failed: {err}"),
    };
    let expected_id = pubsub_message_identity(sub, "987654321");
    match &decoded[0] {
        WolverineDecoded::Message(env) => assert_eq!(env.envelope.id(), expected_id),
        other => panic!("expected message, got {other:?}"),
    }

    // 2. Native Raddle canonical content-type is rejected.
    let native_attrs = BTreeMap::from([(
        "content-type".to_owned(),
        "application/vnd.raddle.envelope+json".to_owned(),
    )]);
    assert_eq!(
        codec
            .decode(sub, "m-native", b"{}", &native_attrs, Some(now))
            .err(),
        Some(WolverineError::Unsupported)
    );

    // 3. Listen-only 3-segment subscription reply-uri is refused.
    let listen_only = WolverineMetadata {
        reply_uri: Some("pubsub://interop-proj/replies-alpha/sub-only".to_owned()),
        ..WolverineMetadata::default()
    };
    assert_eq!(
        codec.validate_reply_topic(&listen_only),
        Err(WolverineError::UnallowlistedReplyUri)
    );

    // 4. Dead-letter framing targets wlvrn.dead-letter style attributes and empty ordering key.
    assert_eq!(DEFAULT_DEAD_LETTER_TOPIC, "wlvrn.dead-letter");
    let failed_env = sample_envelope(Some("grp-1"));
    let failure = Failure {
        exception_type: "InvalidOperationException".to_owned(),
        message: "boom".to_owned(),
        stack: "line1\nline2".to_owned(),
        failed_at: now,
        attempts: 3,
    };
    let dlq_msg = match codec.encode_dead_letter(
        "interop-proj",
        "readings",
        &failed_env,
        &WolverineMetadata::default(),
        &failure,
    ) {
        Ok(m) => m,
        Err(err) => panic!("encode_dead_letter failed: {err}"),
    };
    assert!(dlq_msg.ordering_key.is_empty());
    assert_eq!(
        dlq_msg
            .attributes
            .get("original-destination")
            .map(String::as_str),
        Some("pubsub://interop-proj/readings")
    );
    assert_eq!(
        dlq_msg.attributes.get("exception-type").map(String::as_str),
        Some("InvalidOperationException")
    );
    assert_eq!(
        dlq_msg.attributes.get("attempts").map(String::as_str),
        Some("3")
    );
    let dlq_decoded = codec.decode(
        sub,
        &Uuid::new_v4().to_string(),
        &dlq_msg.data,
        &dlq_msg.attributes,
        None,
    );
    match dlq_decoded {
        Ok(items) => match &items[0] {
            WolverineDecoded::Message(env) => {
                let dlq = env.metadata.dlq.as_ref();
                assert_eq!(
                    dlq.and_then(|d| d.original_destination.as_deref()),
                    Some("pubsub://interop-proj/readings")
                );
                assert_eq!(
                    dlq.and_then(|d| d.exception_type.as_deref()),
                    Some("InvalidOperationException")
                );
            }
            other => panic!("expected message, got {other:?}"),
        },
        Err(err) => panic!("dlq decode failed: {err}"),
    }
}
