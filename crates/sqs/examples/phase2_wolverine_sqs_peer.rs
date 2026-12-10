//! Phase 2 Wolverine V6.62.0 bidirectional Amazon SQS (Floci 2.6.0) peer CLI.
//!
//! Invoked by `runners/run-tier1-brokers.sh` (`--profile sqs --broker-uri
//! <http://127.0.0.1:port> --tenant <tenant>`) or standalone (`--mode verify|send|receive`).
//!
//! **Held boundary:** covers Standard SQS outbound send delay (`DelaySeconds`
//! `1..=900`) and visibility-timeout retry (`ChangeMessageVisibilityBatch`) only;
//! SQS scheduled handler retry (delete + delayed republish) remains excluded.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use aws_sdk_sqs::config::{Credentials, Region};
use raddle::wire::{Envelope, WireMessage};
use raddle_serialization::wolverine::uri::ReplyUriPrefix;
use raddle_serialization::wolverine::{
    ReplyUriAllowlist, WolverineAliasRegistry, WolverineDecoded, WolverineEndpointBinding,
    WolverineLimits, WolverineMetadata,
};
use raddle_serialization::{EndpointCodecs, Limits, Registry};
use raddle_sqs::wolverine::{
    WolverineSqsCodec, WolverineSqsEnvelopeMapper, WolverineSqsIdentityScope, WolverineSqsPeer,
};
use raddle_sqs::{
    EnvelopeMapper, Publisher, QueueDefinition, QueueName, ReceiveSettings, Receiver, Route,
    Timing, Topology,
};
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
        inbound: "interop-sqs-out".to_owned(),
        outbound: "interop-sqs-rust-check".to_owned(),
        sensor: "sensor-7".to_owned(),
        sequence: 42,
        note: "München 🌐".to_owned(),
        timeout_seconds: 20,
    };

    let mut iter = std::env::args().skip(1);
    while let Some(flag) = iter.next() {
        match flag.as_str() {
            "--profile" => {
                let value = iter.next().ok_or("--profile requires a value")?;
                if !matches!(value.as_str(), "sqs" | "aws-sqs") {
                    return Err(format!("unsupported profile for SQS peer: {value}").into());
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

fn build_sqs_client(endpoint: &str) -> Result<aws_sdk_sqs::Client, Box<dyn std::error::Error>> {
    let parsed = Url::parse(endpoint)?;
    let loopback = match parsed.host() {
        Some(url::Host::Domain("localhost")) => true,
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        _ => false,
    };
    if parsed.scheme() != "https" && !(parsed.scheme() == "http" && loopback) {
        return Err("SQS endpoint must be HTTPS or numeric loopback HTTP".into());
    }
    let config = aws_sdk_sqs::Config::builder()
        .behavior_version_latest()
        .region(Region::new("us-east-1"))
        .credentials_provider(Credentials::new(
            "ignore",
            "ignore",
            None,
            None,
            "raddle-floci",
        ))
        .endpoint_url(endpoint)
        .build();
    Ok(aws_sdk_sqs::Client::from_conf(config))
}

fn build_codec() -> Result<WolverineSqsCodec, Box<dyn std::error::Error>> {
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
    allowlist.allow_prefix(ReplyUriPrefix::SqsQueue {
        prefix: "wolverine-reply-".to_owned(),
    })?;

    let binding = Arc::new(
        WolverineEndpointBinding::new(
            Arc::new(aliases),
            codecs,
            WolverineLimits::default(),
            Arc::new(allowlist),
        )?
        .with_foreign_dispatch(true),
    );
    Ok(WolverineSqsCodec::new(binding))
}

async fn receive_reading(
    peer: &WolverineSqsPeer,
    receiver: &mut Receiver,
    scope: &WolverineSqsIdentityScope,
    timeout: Duration,
) -> Result<(PutReading, WolverineMetadata), Box<dyn std::error::Error>> {
    let deadline = Instant::now() + timeout;
    loop {
        if Instant::now() >= deadline {
            return Err("timed out waiting for SQS Wolverine Base64 binary message".into());
        }
        let batch = peer.receive_decoded(receiver, None, Some(scope)).await?;
        for (mut delivery, _, decoded) in batch {
            match decoded {
                WolverineDecoded::Message(msg) => {
                    let reading = msg.envelope.decode::<PutReading>()?;
                    peer.complete(receiver, &mut delivery).await?;
                    return Ok((reading, msg.metadata));
                }
                WolverineDecoded::Control { .. } => {
                    peer.complete(receiver, &mut delivery).await?;
                }
                other => return Err(format!("unexpected SQS disposition: {other:?}").into()),
            }
        }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = parse_args()?;
    let client = build_sqs_client(&args.broker_uri)?;
    let topology = Topology::new(client.clone(), Timing::default());
    let codec = build_codec()?;
    let peer = WolverineSqsPeer::new(codec.clone());
    let mapper: Arc<dyn EnvelopeMapper> = Arc::new(WolverineSqsEnvelopeMapper::new(codec));
    let timeout = Duration::from_secs(args.timeout_seconds);

    let mut dotnet_received = Vec::new();
    let mut rust_standard_delay_verified = false;
    let mut rust_sent = false;

    match args.mode.as_str() {
        "receive" => {
            let queue = topology
                .resolve(&QueueName::new(&args.inbound)?, None)
                .await?;
            let settings = ReceiveSettings {
                wait_seconds: 1,
                visibility_seconds: 20,
                batch_size: 1,
                max_in_flight: 1,
                delete_batch_size: 1,
                ..ReceiveSettings::default()
            };
            let mut receiver = Receiver::new(client, queue, settings)?.mapper(mapper);
            let scope = WolverineSqsIdentityScope {
                broker: args.broker_uri.clone(),
                tenant_id: Some(args.tenant.clone()),
                queue_name: args.inbound.clone(),
            };
            let (reading, meta) = receive_reading(&peer, &mut receiver, &scope, timeout).await?;
            dotnet_received.push(serde_json::json!({
                "sensor": reading.sensor,
                "sequence": reading.sequence,
                "note": reading.note,
                "id": meta.id.map(|id| id.to_string()),
            }));
        }
        "send" => {
            let queue = topology
                .declare(QueueDefinition::new(QueueName::new(&args.outbound)?))
                .await?;
            let routes =
                BTreeMap::from([("outbound".to_owned(), Route::new(queue).mapper(mapper))]);
            let publisher = Publisher::new(client, routes, Timing::default())?;
            let reading = PutReading {
                sensor: args.sensor.clone(),
                sequence: args.sequence,
                note: Some(args.note.clone()),
            };
            let envelope = Envelope::encode(&reading)?;
            peer.publish_standard(&publisher, "outbound", &envelope, None)
                .await?;
            rust_sent = true;
        }
        "verify" => {
            // 1. W->R: drain and verify .NET Base64 binary PutReading queued on interop-sqs-out.
            let inbound_queue = topology
                .resolve(&QueueName::new(&args.inbound)?, None)
                .await?;
            let settings = ReceiveSettings {
                wait_seconds: 1,
                visibility_seconds: 20,
                batch_size: 1,
                max_in_flight: 1,
                delete_batch_size: 1,
                ..ReceiveSettings::default()
            };
            let mut inbound_rx = Receiver::new(client.clone(), inbound_queue, settings.clone())?
                .mapper(Arc::clone(&mapper));
            let inbound_scope = WolverineSqsIdentityScope {
                broker: args.broker_uri.clone(),
                tenant_id: Some(args.tenant.clone()),
                queue_name: args.inbound.clone(),
            };
            let (reading, meta) =
                receive_reading(&peer, &mut inbound_rx, &inbound_scope, timeout).await?;
            dotnet_received.push(serde_json::json!({
                "sensor": reading.sensor,
                "sequence": reading.sequence,
                "note": reading.note,
                "id": meta.id.map(|id| id.to_string()),
            }));

            // 2. R->Floci->R: Standard outbound DelaySeconds = 1 (outbound send delay ONLY;
            //    SQS scheduled handler retry remains excluded).
            let suffix = Uuid::new_v4().simple().to_string();
            let temp_name = format!("{}-{}", args.outbound, &suffix[..8]);
            let temp_queue = topology
                .declare(QueueDefinition::new(QueueName::new(&temp_name)?))
                .await?;
            let routes = BTreeMap::from([(
                "delayed".to_owned(),
                Route::new(temp_queue.clone()).mapper(Arc::clone(&mapper)),
            )]);
            let publisher = Publisher::new(client.clone(), routes, Timing::default())?;
            let probe = PutReading {
                sensor: args.sensor.clone(),
                sequence: args.sequence + 1,
                note: Some(args.note.clone()),
            };
            let envelope = Envelope::encode(&probe)?;
            peer.publish_standard_delayed(&publisher, "delayed", &temp_queue, &envelope, 1)
                .await?;

            let mut temp_rx = Receiver::new(client, temp_queue.clone(), settings)?.mapper(mapper);
            let temp_scope = WolverineSqsIdentityScope {
                broker: args.broker_uri.clone(),
                tenant_id: Some(args.tenant.clone()),
                queue_name: temp_name,
            };
            let (echo, _) = receive_reading(&peer, &mut temp_rx, &temp_scope, timeout).await?;
            let _ = topology.delete(&temp_queue).await;
            if echo != probe {
                return Err("SQS Standard outbound delayed round-trip payload mismatch".into());
            }
            rust_standard_delay_verified = true;
            rust_sent = true;
        }
        other => return Err(format!("unsupported mode: {other}").into()),
    }

    println!(
        "{}",
        serde_json::json!({
            "ok": true,
            "profile": "sqs",
            "mode": args.mode,
            "tenant": args.tenant,
            "inbound": args.inbound,
            "outbound": args.outbound,
            "dotnetReceived": dotnet_received,
            "rustSent": rust_sent,
            "rustStandardDelayVerified": rust_standard_delay_verified,
        })
    );
    Ok(())
}
