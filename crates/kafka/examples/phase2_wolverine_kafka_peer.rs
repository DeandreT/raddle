//! Phase 2 Wolverine V6.62.0 bidirectional Apache Kafka 4.1.2 peer CLI.
//!
//! Invoked by `runners/run-tier1-brokers.sh` (`--profile kafka --broker-uri
//! <127.0.0.1:port> --tenant <tenant>`) or standalone (`--mode verify|send|receive|application`).

#[path = "phase2_wolverine_kafka_peer/application.rs"]
mod application;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use raddle::wire::{Envelope, WireMessage};
use raddle_kafka::wolverine::{
    WolverineKafkaCodec, WolverineKafkaIdentityScope, WolverineKafkaPeer, interop_limits,
};
use raddle_kafka::{
    ClientSettings, CommitStrategy, ConsumerSettings, Membership, Publisher, Receiver, Topic,
};
use raddle_serialization::wolverine::uri::ReplyUriPrefix;
use raddle_serialization::wolverine::{
    ReplyUriAllowlist, WolverineAliasRegistry, WolverineControlKind, WolverineDecoded,
    WolverineEndpointBinding, WolverineLimits, WolverineMetadata,
};
use raddle_serialization::{EndpointCodecs, Limits, Registry};
use rdkafka::config::ClientConfig;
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
    fail_first: bool,
    broker_uri: String,
    tenant: String,
    inbound: String,
    outbound: String,
    group: String,
    sensor: String,
    sequence: u32,
    note: String,
    timeout_seconds: u64,
}

fn parse_args() -> Result<Args, Box<dyn std::error::Error>> {
    let mut args = Args {
        mode: "verify".to_owned(),
        fail_first: false,
        broker_uri: String::new(),
        tenant: "tenant-a".to_owned(),
        inbound: "interop-kafka-out".to_owned(),
        outbound: "interop-kafka-out".to_owned(),
        group: "raddle-phase2-kafka".to_owned(),
        sensor: "sensor-7".to_owned(),
        sequence: 42,
        note: "München 🌐".to_owned(),
        timeout_seconds: 25,
    };

    let mut iter = std::env::args().skip(1);
    while let Some(flag) = iter.next() {
        match flag.as_str() {
            "--profile" => {
                let value = iter.next().ok_or("--profile requires a value")?;
                if value != "kafka" {
                    return Err(format!("unsupported profile for Kafka peer: {value}").into());
                }
            }
            "--mode" => args.mode = iter.next().ok_or("--mode requires a value")?,
            "--fail-first" => args.fail_first = true,
            "--broker-uri" => {
                args.broker_uri = iter.next().ok_or("--broker-uri requires a value")?;
            }
            "--tenant" => args.tenant = iter.next().ok_or("--tenant requires a value")?,
            "--inbound" => args.inbound = iter.next().ok_or("--inbound requires a value")?,
            "--outbound" => args.outbound = iter.next().ok_or("--outbound requires a value")?,
            "--group" => args.group = iter.next().ok_or("--group requires a value")?,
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
    if args.fail_first && args.mode != "application" {
        return Err("--fail-first requires --mode application".into());
    }
    Ok(args)
}

fn build_peer(args: &Args) -> Result<WolverineKafkaPeer, Box<dyn std::error::Error>> {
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
    allowlist.allow_prefix(ReplyUriPrefix::KafkaTopic {
        protocol: "kafka".to_owned(),
        prefix: "wolverine-reply-".to_owned(),
    })?;

    let mut binding = WolverineEndpointBinding::new(
        Arc::new(aliases),
        codecs,
        WolverineLimits::default(),
        Arc::new(allowlist),
    )?;
    if args.mode == "application" {
        for key in application::RPC_MARKERS {
            binding = binding.with_allowlisted_native_header(key)?;
        }
    }
    let scope = WolverineKafkaIdentityScope {
        broker: "kafka".to_owned(),
        tenant_id: Some(args.tenant.clone()),
        group_id: args.group.clone(),
    };
    Ok(WolverineKafkaPeer::new(
        WolverineKafkaCodec::new(Arc::new(binding)),
        Some(scope),
    ))
}

fn client_settings(broker_uri: &str) -> Result<ClientSettings, Box<dyn std::error::Error>> {
    let bootstrap = broker_uri
        .strip_prefix("kafka://")
        .unwrap_or(broker_uri)
        .trim_end_matches('/');
    let mut native = ClientConfig::new();
    native
        .set("bootstrap.servers", bootstrap)
        .set("security.protocol", "plaintext")
        .set("enable.idempotence", "true")
        .set("isolation.level", "read_committed");
    let mut limits = interop_limits();
    limits.deadline = Duration::from_secs(20);
    Ok(ClientSettings::try_new(native, limits)?)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = parse_args()?;
    let peer = build_peer(&args)?;
    if args.mode == "application" {
        return application::run(&args, peer.codec().clone()).await;
    }
    let timeout = Duration::from_secs(args.timeout_seconds);

    let mut messages_decoded = Vec::new();
    let mut tombstones_decoded = Vec::new();
    let mut rust_published = None;

    if matches!(args.mode.as_str(), "verify" | "receive") {
        let settings = client_settings(&args.broker_uri)?;
        let consumer = ConsumerSettings::try_new(
            &args.group,
            vec![Topic::try_new(&args.inbound)?],
            Membership::Classic,
            None,
            CommitStrategy::PerMessage,
        )?
        .from_beginning();
        let mut receiver = Receiver::connect(settings, consumer).await?;
        let deadline = Instant::now() + timeout;
        let expect_tombstone = args.mode == "verify";

        while Instant::now() < deadline {
            if !messages_decoded.is_empty() && (!expect_tombstone || !tombstones_decoded.is_empty())
            {
                break;
            }
            let Some(outcome) = peer.receive_one(&mut receiver).await? else {
                continue;
            };
            match outcome {
                Ok((received, delivery)) => {
                    match delivery.decoded {
                        WolverineDecoded::Message(msg) => {
                            let reading = msg.envelope.decode::<PutReading>()?;
                            messages_decoded.push(serde_json::json!({
                                "sensor": reading.sensor,
                                "sequence": reading.sequence,
                                "note": reading.note,
                                "id": msg.envelope.id().to_string(),
                                "partition": delivery.coordinates.partition,
                                "offset": delivery.coordinates.offset,
                                "key": delivery.key,
                            }));
                        }
                        WolverineDecoded::Control {
                            kind: WolverineControlKind::KafkaTombstone,
                            ..
                        } => {
                            tombstones_decoded.push(serde_json::json!({
                                "key": delivery.key,
                                "partition": delivery.coordinates.partition,
                                "offset": delivery.coordinates.offset,
                            }));
                        }
                        WolverineDecoded::Control { .. } => {}
                        other => {
                            return Err(format!("unexpected Kafka disposition: {other:?}").into());
                        }
                    }
                    receiver.complete(&received).await?;
                }
                Err((_, err)) => return Err(format!("Kafka Wolverine decode error: {err}").into()),
            }
        }
        receiver.flush().await?;
        receiver.shutdown().await?;

        if messages_decoded.is_empty() {
            return Err("timed out waiting for .NET Kafka PutReading".into());
        }
        if expect_tombstone && tombstones_decoded.is_empty() {
            return Err("timed out waiting for .NET Kafka tombstone record".into());
        }
    }

    if matches!(args.mode.as_str(), "verify" | "send") {
        let settings = client_settings(&args.broker_uri)?;
        let routes = BTreeMap::from([("outbound".to_owned(), Topic::try_new(&args.outbound)?)]);
        let publisher = Publisher::connect(settings, routes).await?;
        let reading = PutReading {
            sensor: args.sensor.clone(),
            sequence: args.sequence + 1,
            note: Some(args.note.clone()),
        };
        let envelope = Envelope::encode(&reading)?;
        let meta = WolverineMetadata {
            source: Some("raddle://kafka-peer".to_owned()),
            correlation_id: Some("raddle-kafka-corr-1".to_owned()),
            ..WolverineMetadata::default()
        };
        let publication = peer
            .publish(&publisher, "outbound", &envelope, &meta, Some(&args.sensor))
            .await?;
        rust_published = Some(serde_json::json!({
            "topic": args.outbound,
            "partition": publication.partition,
            "offset": publication.offset,
            "id": envelope.id().to_string(),
        }));
        publisher.shutdown().await?;
    }

    if !matches!(args.mode.as_str(), "verify" | "send" | "receive") {
        return Err(format!("unsupported mode: {}", args.mode).into());
    }

    println!(
        "{}",
        serde_json::json!({
            "ok": true,
            "profile": "kafka",
            "mode": args.mode,
            "tenant": args.tenant,
            "inbound": args.inbound,
            "outbound": args.outbound,
            "messagesDecoded": messages_decoded,
            "tombstonesDecoded": tombstones_decoded,
            "rustPublished": rust_published,
        })
    );
    Ok(())
}
