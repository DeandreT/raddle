//! Codec checks and an explicit real JetStream publication fixture.
#![cfg(feature = "wolverine-interop")]

use std::sync::Arc;

use async_nats::HeaderMap;
use chrono::{DateTime, Utc};
use raddle::wire::{Envelope, WireMessage};
use raddle_nats::wolverine::{
    DLQ_ORIGINAL_SUBJECT_HEADER, WolverineJetStreamIdentityScope, WolverineNatsCodec,
    WolverineNatsFailure,
};
use raddle_serialization::wolverine::identity::jetstream_message_identity;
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

fn sample_utc() -> Result<DateTime<Utc>, Box<dyn std::error::Error>> {
    DateTime::from_timestamp(1_796_826_605, 123_456_000).ok_or_else(|| "invalid timestamp".into())
}

#[tokio::test]
#[ignore = "requires disposable real JetStream via RADDLE_NATS_URL"]
async fn direct_dedup_retains_the_first_original_and_never_forwards_a_received_key()
-> Result<(), Box<dyn std::error::Error>> {
    use raddle_nats::{
        Core, JetStream, Provision, Route, StreamConfig, wolverine::WolverineNatsPeer,
    };
    let url = std::env::var("RADDLE_NATS_URL")?;
    let name = format!("keys_{}", Uuid::new_v4().simple());
    let bus = Core::connect(
        &url,
        raddle_nats::ConnectOptions::new(),
        vec![Route {
            alias: "send".into(),
            subject: name.clone(),
        }],
        Default::default(),
    )
    .await?;
    let js = JetStream::new(bus, None)?;
    js.provision_stream(
        StreamConfig {
            name: name.clone(),
            subjects: vec![name.clone()],
            ..Default::default()
        },
        Provision::Create,
    )
    .await?;
    let mut stream = async_nats::jetstream::new(async_nats::connect(url).await?)
        .get_stream(&name)
        .await?;
    let peer = WolverineNatsPeer::new(sample_codec()?, None);
    let reading = |sequence| PutReading {
        sensor: "sensor".into(),
        sequence,
        note: None,
    };
    let first = Envelope::encode(&reading(1))?;
    let second = Envelope::encode(&reading(2))?;
    assert_ne!(first.id(), second.id());
    let mut explicit = WolverineMetadata::default();
    explicit
        .foreign_headers
        .insert("Nats-Msg-Id".into(), "business-key".into());
    for (name, value) in [
        ("Nats-Msg-Id", ""),
        ("Nats-Msg-Id", "bad\nvalue"),
        ("Nats-Msg-Id", " padded "),
        ("nats-msg-id", "second"),
        ("nAtS-Schedule", "@every 1s"),
        ("Nats-Expected-Stream", "bad"),
        ("Nats-Msg-Id", &"x".repeat(257)),
    ] {
        let mut invalid = explicit.clone();
        invalid.foreign_headers.insert(name.into(), value.into());
        assert!(matches!(
            peer.send_jetstream(&js, "send", &first, &invalid, None)
                .await,
            Err(raddle_nats::Error::Invalid(_))
        ));
    }
    assert!(matches!(
        peer.schedule_jetstream(
            &js,
            &name,
            "send",
            ".scheduled",
            &first,
            &explicit,
            Utc::now() + chrono::Duration::minutes(5),
        )
        .await,
        Err(raddle_nats::Error::Invalid(_))
    ));
    let mut duplicate = HeaderMap::new();
    duplicate.append("Nats-Msg-Id", "a");
    duplicate.append("Nats-Msg-Id", "b");
    assert!(matches!(
        js.send_wolverine("send", duplicate, Some("c".into()), vec![1])
            .await,
        Err(raddle_nats::Error::Invalid(_))
    ));
    assert_eq!(stream.info().await?.state.last_sequence, 0);
    let sent = peer
        .send_jetstream(&js, "send", &first, &explicit, None)
        .await?;
    let again = peer
        .send_jetstream(&js, "send", &second, &explicit, None)
        .await?;
    assert!(!sent.duplicate && again.duplicate);
    assert_eq!(sent.sequence, again.sequence);
    assert_eq!(stream.info().await?.state.messages, 1);
    let raw = stream.get_raw_message(sent.sequence).await?;
    assert_eq!(
        raw.headers.get("Nats-Msg-Id").map(|v| v.as_str()),
        Some("business-key")
    );
    let WolverineDecoded::Message(decoded) =
        peer.codec()
            .decode_header_map(None, Some(&raw.headers), &raw.payload, None, None)?
    else {
        return Err("missing original".into());
    };
    assert_eq!(decoded.envelope.id(), first.id());
    assert_eq!(decoded.envelope.decode::<PutReading>()?, reading(1));
    assert!(!decoded.metadata.foreign_headers.contains_key("Nats-Msg-Id"));
    let forwarded = peer
        .send_jetstream(&js, "send", &second, &decoded.metadata, None)
        .await?;
    assert!(!forwarded.duplicate);
    let raw = stream.get_raw_message(forwarded.sequence).await?;
    assert_eq!(
        raw.headers.get("Nats-Msg-Id").map(|v| v.as_str()),
        Some(second.id().to_string().as_str())
    );
    assert_eq!(stream.info().await?.state.messages, 2);
    Ok(())
}

#[test]
fn incoming_publication_keys_never_become_outgoing_controls()
-> Result<(), Box<dyn std::error::Error>> {
    let codec = sample_codec()?;
    let original = Envelope::encode(&PutReading {
        sensor: "sensor".into(),
        sequence: 1,
        note: None,
    })?;
    let mut wire = codec.encode(&original, &WolverineMetadata::default(), None)?;
    wire.headers.append("Nats-Msg-Id", "received");
    wire.headers.append("Nats-Msg-Id", "duplicate");
    wire.headers.append("nAtS-MsG-iD", "variant");
    let WolverineDecoded::Message(decoded) =
        codec.decode_header_map(None, Some(&wire.headers), &wire.body, None, None)?
    else {
        return Err("missing original".into());
    };
    assert_eq!(decoded.envelope.id(), original.id());
    assert!(
        !decoded
            .metadata
            .foreign_headers
            .keys()
            .any(|key| key.eq_ignore_ascii_case("Nats-Msg-Id"))
    );
    let forward = codec.encode(&decoded.envelope, &decoded.metadata, None)?;
    assert_eq!(forward.msg_id, original.id().to_string());
    assert!(forward.headers.get("Nats-Msg-Id").is_none());
    Ok(())
}

fn sample_codec() -> Result<WolverineNatsCodec, Box<dyn std::error::Error>> {
    let mut registry = Registry::default();
    registry.json::<PutReading>()?;
    let codecs = Arc::new(EndpointCodecs::new(Arc::new(registry), Limits::default())?);
    let mut aliases = WolverineAliasRegistry::default();
    aliases.register_identity::<PutReading>("interop.put-reading", 1)?;
    let mut allowlist = ReplyUriAllowlist::new();
    allowlist.allow_prefix(ReplyUriPrefix::NatsSubject {
        protocol: "nats".into(),
        prefix: "wolverine.response.".into(),
    })?;
    allowlist.allow_prefix(ReplyUriPrefix::NatsSubject {
        protocol: "nats".into(),
        prefix: "_INBOX.".into(),
    })?;
    let binding = Arc::new(WolverineEndpointBinding::new(
        Arc::new(aliases),
        codecs,
        WolverineLimits::default(),
        Arc::new(allowlist),
    )?);
    Ok(WolverineNatsCodec::new(binding))
}

#[test]
fn nats_v7_timestamps_preserve_ticks_and_read_legacy_headers()
-> Result<(), Box<dyn std::error::Error>> {
    let legacy = sample_codec()?;
    let v7 = legacy.clone().with_v7_timestamps();
    let sent = sample_utc()? + chrono::TimeDelta::nanoseconds(700);
    let scheduled = DateTime::parse_from_rfc3339("2026-12-09T14:30:06.0000001Z")?.to_utc();
    let deadline = DateTime::parse_from_rfc3339("2026-12-09T14:30:07.9999999Z")?.to_utc();
    let envelope = Envelope::with_identity(
        Uuid::new_v4(),
        sent,
        &PutReading {
            sensor: "clock".into(),
            sequence: 7,
            note: None,
        },
    )?;
    let meta = WolverineMetadata {
        // The canonical creation time wins over a stale sidecar.
        sent_at: Some(sample_utc()?),
        time_to_send: Some(scheduled),
        deliver_by: Some(deadline),
        ..Default::default()
    };
    let old = legacy.encode(&envelope, &meta, None)?;
    let mut wire = v7.encode(&envelope, &meta, None)?;
    assert_eq!(wire.body, old.body);
    assert_eq!(wire.msg_id, old.msg_id);
    for (key, previous, current) in [
        (
            "sent-at",
            "2026-12-09 14:30:05:123456 Z",
            "2026-12-09T14:30:05.1234567+00:00",
        ),
        (
            "time-to-send",
            "2026-12-09 14:30:06:000000 Z",
            "2026-12-09T14:30:06.0000001+00:00",
        ),
        (
            "deliver-by",
            "2026-12-09 14:30:07:999999 Z",
            "2026-12-09T14:30:07.9999999+00:00",
        ),
    ] {
        assert_eq!(old.headers.get(key).map(|v| v.as_str()), Some(previous));
        assert_eq!(wire.headers.get(key).map(|v| v.as_str()), Some(current));
    }
    let decode = |codec: &WolverineNatsCodec, headers: &HeaderMap| {
        let WolverineDecoded::Message(message) =
            codec.decode_header_map(None, Some(headers), &old.body, None, None)?
        else {
            return Err(WolverineError::Malformed);
        };
        assert_eq!(message.envelope.id(), envelope.id());
        assert_eq!(
            message.metadata.sent_at,
            Some(message.envelope.created_at())
        );
        Ok((
            message.envelope.created_at(),
            message.metadata.time_to_send,
            message.metadata.deliver_by,
        ))
    };
    let precise = (sent, Some(scheduled), Some(deadline));
    for reader in [&legacy, &v7] {
        assert_eq!(decode(reader, &wire.headers)?, precise);
        assert_eq!(
            decode(reader, &old.headers)?,
            (
                sample_utc()?,
                Some(scheduled - chrono::TimeDelta::nanoseconds(100)),
                Some(deadline - chrono::TimeDelta::nanoseconds(900)),
            )
        );
    }
    // Equivalent instants with a date rollover, negative offset and UTC Z.
    wire.headers
        .insert("sent-at", "2026-12-10T00:30:05.1234567+10:00");
    wire.headers
        .insert("time-to-send", "2026-12-09T06:30:06.0000001-08:00");
    wire.headers
        .insert("deliver-by", "2026-12-09T14:30:07.9999999Z");
    assert_eq!(decode(&v7, &wire.headers)?, precise);
    Ok(())
}

#[test]
fn nats_dual_reply_to_and_reply_uri_non_inbox_allowlist_and_round_trip()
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
    let meta = WolverineMetadata {
        correlation_id: Some("corr-nats-7".into()),
        reply_requested: Some("interop.reading-receipt.V1".into()),
        ..WolverineMetadata::default()
    };

    let wire = codec.encode(&envelope, &meta, Some("wolverine.response.svc.1.abc"))?;
    assert_eq!(wire.msg_id, "11111111-2222-4333-8444-555555555555");
    assert_eq!(
        wire.reply_to.as_deref(),
        Some("wolverine.response.svc.1.abc")
    );
    assert_eq!(
        wire.headers.get("reply-uri").map(|v| v.as_str()),
        Some("nats://subject/wolverine.response.svc.1.abc")
    );
    assert_eq!(
        wire.headers.get(PROTOCOL_VERSION_KEY).map(|v| v.as_str()),
        Some(PROTOCOL_VERSION_VALUE)
    );

    let decoded = codec.decode_header_map(
        wire.reply_to.as_deref(),
        Some(&wire.headers),
        &wire.body,
        None,
        None,
    )?;
    let WolverineDecoded::Message(received) = decoded else {
        return Err("expected Message disposition".into());
    };
    assert_eq!(received.envelope.id(), id);
    assert_eq!(received.envelope.decode::<PutReading>()?, msg);
    assert_eq!(
        codec.validate_reply_subject(&received.metadata, wire.reply_to.as_deref())?,
        "wolverine.response.svc.1.abc"
    );

    // Unallowlisted reply subject is refused.
    assert_eq!(
        codec.validate_reply_subject(&WolverineMetadata::default(), Some("attacker.reply")),
        Err(WolverineError::UnallowlistedReplyUri)
    );
    Ok(())
}

#[test]
fn nats_bare_lf_dlq_values_allowed_cr_nul_rejected_and_jetstream_uuidv5()
-> Result<(), Box<dyn std::error::Error>> {
    let codec = sample_codec()?;
    let now = sample_utc()?;
    let body = serde_json::to_vec(&PutReading {
        sensor: "sensor-7".into(),
        sequence: 5,
        note: None,
    })?;
    let scope = WolverineJetStreamIdentityScope {
        transport: "nats".into(),
        tenant_id: Some("tenant-a".into()),
        stream: "INTEROP".into(),
        stream_created_utc_ticks: 639_000_000_000_000_000,
        consumer: "orders-consumer".into(),
    };

    // Bare '\n' in multiline exception-stack is permitted on interop paths.
    let decoded = codec.decode_pairs(
        Some("wolverine.response.node.req1"),
        [
            ("message-type", "interop.put-reading.V1"),
            ("sent-at", "2026-12-09 14:30:05:123456 Z"),
            (
                "exception-stack",
                "at Handler.Handle()\nat Pipeline.Invoke()",
            ),
            (PROTOCOL_VERSION_KEY, PROTOCOL_VERSION_VALUE),
        ],
        &body,
        Some(scope.derive(77)),
        Some(now),
    )?;
    let WolverineDecoded::Message(msg) = decoded else {
        return Err("expected Message disposition".into());
    };
    let expected = jetstream_message_identity(
        "nats",
        Some("tenant-a"),
        "INTEROP",
        639_000_000_000_000_000,
        "orders-consumer",
        77,
    );
    assert_eq!(msg.envelope.id(), expected);
    assert_eq!(
        msg.metadata
            .dlq
            .as_ref()
            .and_then(|d| d.exception_stack.as_deref()),
        Some("at Handler.Handle()\nat Pipeline.Invoke()")
    );
    assert_eq!(
        msg.metadata.reply_uri.as_deref(),
        Some("nats://subject/wolverine.response.node.req1")
    );

    // '\r' and '\0' in headers are strictly rejected.
    assert_eq!(
        codec
            .decode_pairs(
                None,
                [
                    ("message-type", "interop.put-reading.V1"),
                    ("x-bad", "line1\r\nline2"),
                ],
                &body,
                Some(expected),
                Some(now),
            )
            .err(),
        Some(WolverineError::Malformed)
    );
    assert_eq!(
        codec
            .decode_pairs(
                None,
                [
                    ("message-type", "interop.put-reading.V1"),
                    ("x-bad", "nul\0byte"),
                ],
                &body,
                Some(expected),
                Some(now),
            )
            .err(),
        Some(WolverineError::Malformed)
    );

    // Nats-Schedule control message is rejected from normal message decoding.
    assert_eq!(
        codec
            .decode_pairs(
                None,
                [
                    ("message-type", "interop.put-reading.V1"),
                    ("Nats-Schedule", "@at 2026-12-09T14:35:00Z"),
                ],
                &body,
                Some(expected),
                Some(now),
            )
            .err(),
        Some(WolverineError::Unsupported)
    );
    Ok(())
}

#[test]
fn nats_jetstream_dlq_strips_case_sensitive_nats_controls_and_keeps_lowercase_diagnostics()
-> Result<(), Box<dyn std::error::Error>> {
    let codec = sample_codec()?;
    let mut original = HeaderMap::new();
    original.insert("message-type", "interop.put-reading.V1");
    original.insert("id", "11111111-2222-4333-8444-555555555555");
    original.insert("sent-at", "2026-12-09 14:30:05:123456 Z");
    original.insert("nats-stream", "INTEROP");
    original.insert("nats-stream-seq", "12");
    original.insert("Nats-Expected-Stream", "INTEROP");
    original.insert("Nats-TTL", "30s");
    original.insert("Nats-Rollup", "sub");

    let body = serde_json::to_vec(&PutReading {
        sensor: "sensor-7".into(),
        sequence: 12,
        note: None,
    })?;
    let (dlq_headers, dlq_msg_id, dlq_body) = codec.encode_dead_letter(
        "interop.in",
        Some(&original),
        &body,
        "11111111-2222-4333-8444-555555555555",
        WolverineNatsFailure {
            exception_type: "System.InvalidOperationException",
            message: "INTEROP-FAIL-42",
            stack: "frame0\r\nframe1",
            failed_at_ms: 1_796_826_605_123,
            attempts: 5,
        },
    )?;

    assert_eq!(
        dlq_msg_id,
        "11111111-2222-4333-8444-555555555555.dead-letter"
    );
    assert_eq!(dlq_body, body);
    assert!(dlq_headers.get("Nats-Expected-Stream").is_none());
    assert!(dlq_headers.get("Nats-TTL").is_none());
    assert!(dlq_headers.get("Nats-Rollup").is_none());
    assert_eq!(
        dlq_headers.get("nats-stream").map(|v| v.as_str()),
        Some("INTEROP")
    );
    assert_eq!(
        dlq_headers
            .get(DLQ_ORIGINAL_SUBJECT_HEADER)
            .map(|v| v.as_str()),
        Some("interop.in")
    );
    assert_eq!(
        dlq_headers.get("original-destination").map(|v| v.as_str()),
        Some("nats://subject/interop.in")
    );
    Ok(())
}
