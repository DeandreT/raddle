//! Phase 2 Wolverine V6.62.0 bidirectional Mosquitto 2.1.2 MQTT 5.0 peer CLI
//! (compatible with both `WolverineFx.MQTT` / MQTTnet 4 and `WolverineFx.Mqtt5`
//! / MQTTnet 5).
//!
//! Invoked by `runners/run-tier1-brokers.sh` (`--profile mqtt --broker-uri
//! <mqtt://127.0.0.1:port> --tenant <tenant>`) or standalone (`--mode verify|send|receive`).

use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::Utc;
use raddle::wire::{Envelope, WireMessage};
use raddle_mqtt::wolverine::{
    WolverineMqttCodec, WolverineMqttPeer, strip_shared_subscription_prefix,
};
use raddle_mqtt::{Acceptance, Bounds, MqttOptions, QoS, Route, Session, Source};
use raddle_serialization::wolverine::uri::ReplyUriPrefix;
use raddle_serialization::wolverine::{
    ReplyUriAllowlist, WolverineAliasRegistry, WolverineControlKind, WolverineDecoded,
    WolverineEndpointBinding, WolverineLimits, WolverineMetadata,
};
use raddle_serialization::{EndpointCodecs, Limits, Registry};
use serde::{Deserialize, Serialize};
use url::Url;
use uuid::Uuid;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct PutReading {
    sensor: String,
    sequence: u32,
    #[serde(default)]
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

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct PutReadingAckOnly {
    sensor: String,
    sequence: u32,
    #[serde(default)]
    note: Option<String>,
}

impl WireMessage for PutReadingAckOnly {
    const NAME: &'static str = "interop.put-reading-ack";
    const VERSION: u32 = 1;
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct PutReadingFail {
    sensor: String,
    sequence: u32,
    token: String,
}

impl WireMessage for PutReadingFail {
    const NAME: &'static str = "interop.put-reading-fail";
    const VERSION: u32 = 1;
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct ReadingV0Control {
    sensor: String,
    sequence: u32,
}

impl WireMessage for ReadingV0Control {
    const NAME: &'static str = "interop.reading-v0";
    const VERSION: u32 = 1;
}

struct Args {
    mode: String,
    broker_uri: String,
    tenant: String,
    inbound: String,
    outbound: String,
    shared_group: String,
    sensor: String,
    sequence: u32,
    note: String,
    timeout_seconds: u64,
}

fn parse_args() -> Result<Args, Box<dyn std::error::Error>> {
    let mut args = Args {
        mode: "verify".to_owned(),
        broker_uri: String::new(),
        tenant: "tenant-a".to_owned(),
        inbound: "interop/mqtt/raddle-check".to_owned(),
        outbound: "interop/mqtt/raddle-check".to_owned(),
        shared_group: "raddle-phase2".to_owned(),
        sensor: "sensor-7".to_owned(),
        sequence: 42,
        note: "München 🌐".to_owned(),
        timeout_seconds: 15,
    };

    let mut iter = std::env::args().skip(1);
    while let Some(flag) = iter.next() {
        match flag.as_str() {
            "--profile" => {
                let value = iter.next().ok_or("--profile requires a value")?;
                if !matches!(value.as_str(), "mqtt" | "mqtt4" | "mqtt5") {
                    return Err(format!("unsupported profile for MQTT peer: {value}").into());
                }
            }
            "--mode" => args.mode = iter.next().ok_or("--mode requires a value")?,
            "--broker-uri" => {
                args.broker_uri = iter.next().ok_or("--broker-uri requires a value")?;
            }
            "--tenant" => args.tenant = iter.next().ok_or("--tenant requires a value")?,
            "--inbound" => args.inbound = iter.next().ok_or("--inbound requires a value")?,
            "--outbound" => args.outbound = iter.next().ok_or("--outbound requires a value")?,
            "--shared-group" => {
                args.shared_group = iter.next().ok_or("--shared-group requires a value")?;
            }
            "--sensor" => args.sensor = iter.next().ok_or("--sensor requires a value")?,
            "--sequence" => {
                let raw = iter.next().ok_or("--sequence requires a value")?;
                args.sequence = raw.parse()?;
            }
            "--note" => args.note = iter.next().ok_or("--note requires a value")?,
            "--timeout-seconds" => {
                let raw = iter.next().ok_or("--timeout-seconds requires a value")?;
                args.timeout_seconds = raw.parse()?;
            }
            other => return Err(format!("unknown argument: {other}").into()),
        }
    }
    if args.broker_uri.is_empty() {
        return Err("--broker-uri is required".into());
    }
    Ok(args)
}

fn parse_host_port(raw: &str) -> Result<(String, u16), Box<dyn std::error::Error>> {
    let normalized = if raw.contains("://") {
        raw.to_owned()
    } else {
        format!("mqtt://{raw}")
    };
    let parsed = Url::parse(&normalized)?;
    let host = parsed
        .host_str()
        .ok_or("MQTT broker URI missing host")?
        .trim_matches(['[', ']'])
        .to_owned();
    let port = parsed.port().unwrap_or(1883);
    Ok((host, port))
}

fn build_codec() -> Result<WolverineMqttCodec, Box<dyn std::error::Error>> {
    let mut registry = Registry::default();
    registry.json::<PutReading>()?;
    registry.json::<ReadingReceipt>()?;
    registry.json::<PutReadingAckOnly>()?;
    registry.json::<PutReadingFail>()?;
    registry.json::<ReadingV0Control>()?;
    let codecs = Arc::new(EndpointCodecs::new(Arc::new(registry), Limits::default())?);

    let mut aliases = WolverineAliasRegistry::default();
    aliases.register_identity::<PutReading>("interop.put-reading", 1)?;
    aliases.register_identity::<ReadingReceipt>("interop.reading-receipt", 1)?;
    aliases.register_identity::<PutReadingAckOnly>("interop.put-reading-ack", 1)?;
    aliases.register_identity::<PutReadingFail>("interop.put-reading-fail", 1)?;
    aliases.register_identity::<ReadingV0Control>("interop.reading-v0", 0)?;

    let mut allowlist = ReplyUriAllowlist::new();
    allowlist.allow_prefix(ReplyUriPrefix::MqttTopic {
        protocol: "mqtt".to_owned(),
        prefix: "wolverine/response/".to_owned(),
    })?;

    let binding = Arc::new(WolverineEndpointBinding::new(
        Arc::new(aliases),
        codecs,
        WolverineLimits::default(),
        Arc::new(allowlist),
    )?);
    Ok(WolverineMqttCodec::new(binding))
}

async fn receive_decoded(
    peer: &mut WolverineMqttPeer<'_>,
    timeout: Duration,
) -> Result<WolverineDecoded, Box<dyn std::error::Error>> {
    let deadline = Instant::now() + timeout;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err("timed out waiting for MQTT 5 Wolverine message".into());
        }
        let step = remaining.min(Duration::from_millis(500));
        let mut batch = peer.receive_batch(4, step).await?;
        if let Some(mut held) = batch.pop() {
            let decoded = peer.decode_held(&held, Some(Utc::now()))?;
            peer.complete(&mut held).await?;
            return Ok(decoded);
        }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = parse_args()?;
    let (host, port) = parse_host_port(&args.broker_uri)?;
    let codec = build_codec()?;
    let client_id = format!("raddle-mqtt-peer-{}", Uuid::new_v4().simple());
    let mut options = MqttOptions::new(client_id, host, port);
    options.set_keep_alive(Duration::from_secs(30));
    let source = Source {
        client: "raddle-phase2".to_owned(),
        tenant: args.tenant.clone(),
        endpoint: "mqtt-peer".to_owned(),
    };
    let routes = vec![Route {
        alias: "outbound".to_owned(),
        topic: args.outbound.clone(),
    }];
    let mut session = Session::new(
        options,
        source,
        routes,
        Bounds {
            timeout: Duration::from_secs(10),
            prefetch: 16,
            ..Bounds::default()
        },
    )?;
    let timeout = Duration::from_secs(args.timeout_seconds);

    let mut received = Vec::new();
    let mut qos1_roundtrip_verified = false;
    let mut intrinsic_clear_verified = false;

    {
        let mut peer = WolverineMqttPeer::new(&mut session, &codec);
        match args.mode.as_str() {
            "send" => {
                let reading = PutReading {
                    sensor: args.sensor.clone(),
                    sequence: args.sequence,
                    note: Some(args.note.clone()),
                };
                let envelope = Envelope::encode(&reading)?;
                let meta = WolverineMetadata {
                    source: Some("raddle://mqtt-peer".to_owned()),
                    correlation_id: Some("raddle-mqtt-corr-1".to_owned()),
                    reply_uri: Some("mqtt://topic/wolverine/response/raddle-peer".to_owned()),
                    ..WolverineMetadata::default()
                };
                let acceptance = peer
                    .publish("outbound", &envelope, &meta, QoS::AtLeastOnce, false)
                    .await?;
                if acceptance != Acceptance::PubAck {
                    return Err(format!("expected QoS 1 PubAck, got {acceptance:?}").into());
                }
            }
            "receive" => {
                if let Some((group, filter)) = strip_shared_subscription_prefix(&args.inbound)? {
                    peer.subscribe_shared(group, filter, QoS::AtLeastOnce)
                        .await?;
                } else {
                    peer.session_mut()
                        .subscribe(&args.inbound, QoS::AtLeastOnce)
                        .await?;
                }
                match receive_decoded(&mut peer, timeout).await? {
                    WolverineDecoded::Message(msg) => {
                        let reading = msg.envelope.decode::<PutReading>()?;
                        received.push(serde_json::json!({
                            "sensor": reading.sensor,
                            "sequence": reading.sequence,
                            "note": reading.note,
                            "id": msg.envelope.id().to_string(),
                        }));
                    }
                    other => return Err(format!("unexpected MQTT disposition: {other:?}").into()),
                }
            }
            "verify" => {
                // 1. Shared subscription ($share/{group}/{topic}) + QoS 1 PutReading round-trip.
                peer.subscribe_shared(&args.shared_group, &args.outbound, QoS::AtLeastOnce)
                    .await?;
                let probe = PutReading {
                    sensor: args.sensor.clone(),
                    sequence: args.sequence,
                    note: Some(args.note.clone()),
                };
                let envelope = Envelope::encode(&probe)?;
                let send_meta = WolverineMetadata {
                    source: Some("raddle://mqtt-peer".to_owned()),
                    correlation_id: Some("raddle-mqtt-roundtrip".to_owned()),
                    reply_uri: Some("mqtt://topic/wolverine/response/raddle-peer".to_owned()),
                    ack_requested: true,
                    ..WolverineMetadata::default()
                };
                let acceptance = peer
                    .publish("outbound", &envelope, &send_meta, QoS::AtLeastOnce, false)
                    .await?;
                if acceptance != Acceptance::PubAck {
                    return Err(format!("expected QoS 1 PubAck, got {acceptance:?}").into());
                }
                match receive_decoded(&mut peer, timeout).await? {
                    WolverineDecoded::Message(msg) => {
                        let echo = msg.envelope.decode::<PutReading>()?;
                        if echo != probe || !msg.metadata.ack_requested {
                            return Err("MQTT QoS 1 round-trip verification mismatch".into());
                        }
                        let reply_topic = codec.validate_reply_topic(&msg.metadata)?;
                        if reply_topic != "wolverine/response/raddle-peer" {
                            return Err("MQTT reply-uri validation mismatch".into());
                        }
                        received.push(serde_json::json!({
                            "sensor": echo.sensor,
                            "sequence": echo.sequence,
                            "note": echo.note,
                            "id": msg.envelope.id().to_string(),
                        }));
                        qos1_roundtrip_verified = true;
                    }
                    other => return Err(format!("expected MQTT Message, got {other:?}").into()),
                }

                // 2. Zero-byte retained binary/intrinsic clear round-trip.
                let clear_id = Uuid::new_v4();
                let clear_acc = peer
                    .publish_intrinsic_clear(
                        "outbound",
                        clear_id,
                        Utc::now(),
                        &WolverineMetadata::default(),
                        QoS::AtLeastOnce,
                    )
                    .await?;
                if clear_acc != Acceptance::PubAck {
                    return Err(format!("expected clear PubAck, got {clear_acc:?}").into());
                }
                match receive_decoded(&mut peer, timeout).await? {
                    WolverineDecoded::Control {
                        kind: WolverineControlKind::MqttIntrinsicClear,
                        ..
                    } => {
                        intrinsic_clear_verified = true;
                    }
                    other => {
                        return Err(
                            format!("expected MqttIntrinsicClear control, got {other:?}").into(),
                        );
                    }
                }
            }
            other => return Err(format!("unsupported mode: {other}").into()),
        }
    }

    session.close().await?;
    println!(
        "{}",
        serde_json::json!({
            "ok": true,
            "profile": "mqtt",
            "mode": args.mode,
            "tenant": args.tenant,
            "inbound": args.inbound,
            "outbound": args.outbound,
            "received": received,
            "qos1RoundtripVerified": qos1_roundtrip_verified,
            "intrinsicClearVerified": intrinsic_clear_verified,
        })
    );
    Ok(())
}
