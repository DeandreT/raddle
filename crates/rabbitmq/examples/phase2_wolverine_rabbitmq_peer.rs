//! Phase 2 Wolverine V6.62.0 bidirectional RabbitMQ 4.4.0 peer CLI.
//!
//! Invoked by `runners/run-tier1-brokers.sh` (`--profile rabbitmq --broker-uri
//! <amqp://...> --tenant <tenant>`) or standalone (`--mode verify|send|receive`).

use std::sync::Arc;
use std::time::{Duration, Instant};

use raddle::wire::{Envelope, WireMessage};
use raddle_rabbitmq::wolverine::{
    WolverineRabbitMqCodec, WolverineRabbitMqPeer, normalize_wolverine_amqp_uri,
};
use raddle_rabbitmq::{Connection, Route};
use raddle_serialization::wolverine::uri::ReplyUriPrefix;
use raddle_serialization::wolverine::{
    ReplyUriAllowlist, WolverineAliasRegistry, WolverineDecoded, WolverineEndpointBinding,
    WolverineLimits, WolverineMetadata,
};
use raddle_serialization::{EndpointCodecs, Limits, Registry};
use serde::{Deserialize, Serialize};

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
        inbound: "interop-rmq-out".to_owned(),
        outbound: "wolverine.response.raddle-peer".to_owned(),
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
                if !matches!(value.as_str(), "rabbitmq" | "rabbit") {
                    return Err(format!("unsupported profile for RabbitMQ peer: {value}").into());
                }
            }
            "--mode" => args.mode = iter.next().ok_or("--mode requires a value")?,
            "--broker-uri" => {
                args.broker_uri = iter.next().ok_or("--broker-uri requires a value")?;
            }
            "--tenant" => args.tenant = iter.next().ok_or("--tenant requires a value")?,
            "--inbound" => args.inbound = iter.next().ok_or("--inbound requires a value")?,
            "--outbound" => args.outbound = iter.next().ok_or("--outbound requires a value")?,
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

fn build_peer() -> Result<WolverineRabbitMqPeer, Box<dyn std::error::Error>> {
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
    allowlist.allow_prefix(ReplyUriPrefix::RabbitMqQueue {
        prefix: "wolverine.response.".to_owned(),
    })?;

    let binding = Arc::new(WolverineEndpointBinding::new(
        Arc::new(aliases),
        codecs,
        WolverineLimits::default(),
        Arc::new(allowlist),
    )?);
    Ok(WolverineRabbitMqPeer::new(WolverineRabbitMqCodec::new(
        binding,
    )))
}

async fn receive_reading(
    peer: &WolverineRabbitMqPeer,
    receiver: &mut raddle_rabbitmq::Receiver,
    timeout: Duration,
) -> Result<(PutReading, WolverineMetadata), Box<dyn std::error::Error>> {
    let deadline = Instant::now() + timeout;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err("timed out waiting for RabbitMQ Wolverine message".into());
        }
        let step = remaining.min(Duration::from_millis(500));
        let Some(outcome) = peer.receive_one(receiver, step, None).await? else {
            continue;
        };
        match outcome {
            Ok(mut delivery) => match delivery.decoded {
                WolverineDecoded::Message(msg) => {
                    let reading = msg.envelope.decode::<PutReading>()?;
                    delivery.held.complete().await?;
                    return Ok((reading, msg.metadata));
                }
                WolverineDecoded::Control { .. } => {
                    delivery.held.complete().await?;
                }
                other => {
                    return Err(format!("unexpected RabbitMQ disposition: {other:?}").into());
                }
            },
            Err((_, err)) => return Err(format!("RabbitMQ Wolverine decode error: {err}").into()),
        }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = parse_args()?;
    let peer = build_peer()?;
    let amqp_uri = normalize_wolverine_amqp_uri(&args.broker_uri);
    let connection = Connection::connect(&amqp_uri).await?;
    let timeout = Duration::from_secs(args.timeout_seconds);

    let mut received_from_dotnet = Vec::new();
    let mut rust_roundtrip_verified = false;
    let mut rust_sent = false;

    match args.mode.as_str() {
        "receive" => {
            let mut receiver = connection.receiver(&args.inbound, 4).await?;
            let (reading, meta) = receive_reading(&peer, &mut receiver, timeout).await?;
            received_from_dotnet.push(serde_json::json!({
                "sensor": reading.sensor,
                "sequence": reading.sequence,
                "note": reading.note,
                "id": meta.id.map(|id| id.to_string()),
                "messageType": meta.message_type,
            }));
            receiver.close().await?;
        }
        "send" => {
            let publisher = connection
                .publisher([Route {
                    alias: "outbound".to_owned(),
                    exchange: String::new(),
                    routing_key: args.outbound.clone(),
                }])
                .await?;
            let reading = PutReading {
                sensor: args.sensor.clone(),
                sequence: args.sequence,
                note: Some(args.note.clone()),
            };
            let envelope = Envelope::encode(&reading)?;
            let meta = WolverineMetadata {
                source: Some("raddle://rabbitmq-peer".to_owned()),
                correlation_id: Some("raddle-rmq-corr-1".to_owned()),
                ..WolverineMetadata::default()
            };
            peer.publish(&publisher, "outbound", None, true, &envelope, &meta)
                .await?;
            publisher.close().await?;
            rust_sent = true;
        }
        "verify" => {
            // 1. W->R: drain and verify the live Wolverine PutReading queued on interop-rmq-out.
            let mut inbound_rx = connection.receiver(&args.inbound, 4).await?;
            let (reading, meta) = receive_reading(&peer, &mut inbound_rx, timeout).await?;
            received_from_dotnet.push(serde_json::json!({
                "sensor": reading.sensor,
                "sequence": reading.sequence,
                "note": reading.note,
                "id": meta.id.map(|id| id.to_string()),
                "messageType": meta.message_type,
            }));
            inbound_rx.close().await?;

            // 2. R->Broker->R: verify durable non-auto-delete reply queue + allowlisted reply-uri.
            let mut reply_rx = peer
                .open_reply_receiver(&connection, &args.outbound, 4)
                .await?;
            let publisher = connection
                .publisher([Route {
                    alias: "reply".to_owned(),
                    exchange: String::new(),
                    routing_key: reply_rx.queue_name.clone(),
                }])
                .await?;
            let probe = PutReading {
                sensor: args.sensor.clone(),
                sequence: args.sequence + 1,
                note: Some(args.note.clone()),
            };
            let envelope = Envelope::encode(&probe)?;
            let reply_uri = format!("rabbitmq://queue/{}", reply_rx.queue_name);
            let send_meta = WolverineMetadata {
                source: Some("raddle://rabbitmq-peer".to_owned()),
                correlation_id: Some("raddle-rmq-roundtrip".to_owned()),
                reply_uri: Some(reply_uri),
                ..WolverineMetadata::default()
            };
            peer.publish(&publisher, "reply", None, true, &envelope, &send_meta)
                .await?;
            let (echo, echo_meta) = receive_reading(&peer, &mut reply_rx.receiver, timeout).await?;
            if echo != probe {
                return Err("RabbitMQ round-trip payload mismatch".into());
            }
            let validated_reply = peer.codec().validate_reply_queue(&echo_meta)?;
            if validated_reply != reply_rx.queue_name {
                return Err("RabbitMQ reply-uri validation mismatch".into());
            }
            publisher.close().await?;
            reply_rx.receiver.close().await?;
            rust_roundtrip_verified = true;
            rust_sent = true;
        }
        other => return Err(format!("unsupported mode: {other}").into()),
    }

    connection.close().await?;
    println!(
        "{}",
        serde_json::json!({
            "ok": true,
            "profile": "rabbitmq",
            "mode": args.mode,
            "tenant": args.tenant,
            "inbound": args.inbound,
            "outbound": args.outbound,
            "dotnetReceived": received_from_dotnet,
            "rustSent": rust_sent,
            "rustRoundtripVerified": rust_roundtrip_verified,
        })
    );
    Ok(())
}
