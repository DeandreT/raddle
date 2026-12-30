//! Phase 2 Wolverine V6.62.0 bidirectional Redis 8.2.9 Streams peer CLI.
//!
//! Invoked by `runners/run-tier1-brokers.sh` (`--profile redis --broker-uri
//! <127.0.0.1:port> --tenant <tenant>`) or standalone (`--mode verify|send|receive`).
//! `--mode application` runs two independent typed originals on isolated loopback.

#[path = "phase2_wolverine_redis_peer/application.rs"]
mod application;

use std::sync::Arc;
use std::time::{Duration, Instant};

use raddle::wire::{Envelope, WireMessage};
use raddle_redis::wolverine::{
    WolverineRedisCodec, WolverineRedisIdentityScope, WolverineRedisPeer,
};
use raddle_redis::{Broker, Config, Durability, GroupStart, Ownership, Route, Source};
use raddle_serialization::wolverine::{
    ReplyUriAllowlist, WolverineAliasRegistry, WolverineDecoded, WolverineEndpointBinding,
    WolverineEndpointUri, WolverineLimits, WolverineMetadata,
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
    group: String,
    redis_db: i32,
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
        inbound: "interop-redis-out".to_owned(),
        outbound: "interop-redis-rust-out".to_owned(),
        group: "raddle-phase2-redis".to_owned(),
        redis_db: 0,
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
                if !matches!(value.as_str(), "redis" | "redis-streams") {
                    return Err(format!("unsupported profile for Redis peer: {value}").into());
                }
            }
            "--mode" => args.mode = iter.next().ok_or("--mode requires a value")?,
            "--broker-uri" => {
                args.broker_uri = iter.next().ok_or("--broker-uri requires a value")?;
            }
            "--tenant" => args.tenant = iter.next().ok_or("--tenant requires a value")?,
            "--inbound" => args.inbound = iter.next().ok_or("--inbound requires a value")?,
            "--outbound" => args.outbound = iter.next().ok_or("--outbound requires a value")?,
            "--group" => args.group = iter.next().ok_or("--group requires a value")?,
            "--redis-db" => {
                let raw = iter.next().ok_or("--redis-db requires a value")?;
                args.redis_db = raw.parse()?;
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

fn normalize_redis_uri(raw: &str, db: i32) -> String {
    if raw.contains("://") {
        raw.to_owned()
    } else {
        format!("redis://{raw}/{db}")
    }
}

fn build_peer(args: &Args) -> Result<WolverineRedisPeer, Box<dyn std::error::Error>> {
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
    allowlist.allow_exact(WolverineEndpointUri::RedisStream {
        db: args.redis_db,
        stream_key: args.outbound.clone(),
    })?;

    let mut binding = WolverineEndpointBinding::new(
        Arc::new(aliases),
        codecs,
        WolverineLimits::default(),
        Arc::new(allowlist),
    )?;
    if args.mode == "application" {
        for key in application::RPC_HEADERS {
            binding = binding.with_allowlisted_native_header(key)?;
        }
    }
    let scope = WolverineRedisIdentityScope {
        broker: "redis".to_owned(),
        tenant_id: Some(args.tenant.clone()),
        database_id: args.redis_db,
        consumer_group: args.group.clone(),
    };
    Ok(WolverineRedisPeer::new(
        WolverineRedisCodec::new(Arc::new(binding)),
        Some(scope),
    ))
}

async fn receive_one_reading(
    peer: &WolverineRedisPeer,
    receiver: &mut raddle_redis::Receiver,
    timeout: Duration,
) -> Result<(PutReading, WolverineMetadata, String), Box<dyn std::error::Error>> {
    let deadline = Instant::now() + timeout;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err("timed out waiting for Redis Streams Wolverine entry".into());
        }
        let step = remaining.min(Duration::from_millis(500));
        let batch = peer
            .receive_batch(receiver, 4, step, Duration::from_secs(30))
            .await?;
        for item in batch {
            match item {
                Ok((mut held, WolverineDecoded::Message(msg))) => {
                    let entry_id = held.id().to_owned();
                    let reading = msg.envelope.decode::<PutReading>()?;
                    held.complete().await?;
                    return Ok((reading, msg.metadata, entry_id));
                }
                Ok((mut held, WolverineDecoded::Control { .. })) => {
                    held.complete().await?;
                }
                Ok((_, other)) => {
                    return Err(format!("unexpected Redis disposition: {other:?}").into());
                }
                Err((_, err)) => return Err(format!("Redis Wolverine decode error: {err}").into()),
            }
        }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = parse_args()?;
    if args.mode == "application" {
        application::validate(&args)?;
    }
    let peer = build_peer(&args)?;
    let redis_uri = normalize_redis_uri(&args.broker_uri, args.redis_db);
    let config = Config {
        durability: Durability::FsyncAlways,
        ..Config::default()
    };
    let routes = vec![
        Route {
            alias: "inbound".to_owned(),
            stream: args.inbound.clone(),
        },
        Route {
            alias: "outbound".to_owned(),
            stream: args.outbound.clone(),
        },
    ];
    let broker = Broker::connect(&redis_uri, config, routes).await?;
    let source = Source {
        client: "raddle-phase2".to_owned(),
        tenant: args.tenant.clone(),
        endpoint: "redis-peer".to_owned(),
    };
    let timeout = Duration::from_secs(args.timeout_seconds);

    let mut dotnet_received = Vec::new();
    let mut rust_published = None;
    let mut rust_roundtrip_verified = false;

    match args.mode.as_str() {
        "application" => return application::run(&args, broker, peer, source).await,
        "receive" => {
            let mut receiver = broker
                .receiver(
                    "inbound",
                    &args.group,
                    source,
                    Ownership::Owned,
                    GroupStart::Beginning,
                )
                .await?;
            let (reading, meta, entry_id) =
                receive_one_reading(&peer, &mut receiver, timeout).await?;
            dotnet_received.push(serde_json::json!({
                "sensor": reading.sensor,
                "sequence": reading.sequence,
                "note": reading.note,
                "entryId": entry_id,
                "id": meta.id.map(|id| id.to_string()),
            }));
        }
        "send" => {
            let reading = PutReading {
                sensor: args.sensor.clone(),
                sequence: args.sequence,
                note: Some(args.note.clone()),
            };
            let envelope = Envelope::encode(&reading)?;
            let meta = WolverineMetadata {
                source: Some("raddle://redis-peer".to_owned()),
                correlation_id: Some("raddle-redis-corr-1".to_owned()),
                ..WolverineMetadata::default()
            };
            let receipt = peer.send(&broker, "outbound", &envelope, &meta).await?;
            rust_published = Some(serde_json::json!({
                "stream": args.outbound,
                "entryId": receipt.id,
                "id": envelope.id().to_string(),
            }));
        }
        "verify" => {
            // 1. W->R: drain and verify .NET Wolverine PutReading from interop-redis-out.
            let mut inbound_rx = broker
                .receiver(
                    "inbound",
                    &args.group,
                    source.clone(),
                    Ownership::Owned,
                    GroupStart::Beginning,
                )
                .await?;
            let (reading, meta, entry_id) =
                receive_one_reading(&peer, &mut inbound_rx, timeout).await?;
            dotnet_received.push(serde_json::json!({
                "sensor": reading.sensor,
                "sequence": reading.sequence,
                "note": reading.note,
                "entryId": entry_id,
                "id": meta.id.map(|id| id.to_string()),
            }));

            // 2. R->Broker->R: round-trip on outbound stream verifying payload + wolverine-* fields.
            let probe = PutReading {
                sensor: args.sensor.clone(),
                sequence: args.sequence + 1,
                note: Some(args.note.clone()),
            };
            let envelope = Envelope::encode(&probe)?;
            let send_meta = WolverineMetadata {
                source: Some("raddle://redis-peer".to_owned()),
                correlation_id: Some("raddle-redis-roundtrip".to_owned()),
                reply_uri: Some(format!(
                    "redis://stream/{}/{}",
                    args.redis_db, args.outbound
                )),
                ..WolverineMetadata::default()
            };
            let receipt = peer
                .send(&broker, "outbound", &envelope, &send_meta)
                .await?;
            rust_published = Some(serde_json::json!({
                "stream": args.outbound,
                "entryId": receipt.id,
                "id": envelope.id().to_string(),
            }));

            let mut out_rx = broker
                .receiver(
                    "outbound",
                    "raddle-phase2-redis-echo",
                    source,
                    Ownership::Owned,
                    GroupStart::Beginning,
                )
                .await?;
            let (echo, echo_meta, _) = receive_one_reading(&peer, &mut out_rx, timeout).await?;
            if echo != probe {
                return Err("Redis Streams round-trip payload mismatch".into());
            }
            let reply_stream = peer
                .codec()
                .validate_reply_stream(&echo_meta, args.redis_db)?;
            if reply_stream != args.outbound {
                return Err("Redis reply-uri validation mismatch".into());
            }
            rust_roundtrip_verified = true;
        }
        other => return Err(format!("unsupported mode: {other}").into()),
    }

    println!(
        "{}",
        serde_json::json!({
            "ok": true,
            "profile": "redis",
            "mode": args.mode,
            "tenant": args.tenant,
            "inbound": args.inbound,
            "outbound": args.outbound,
            "dotnetReceived": dotnet_received,
            "rustPublished": rust_published,
            "rustRoundtripVerified": rust_roundtrip_verified,
        })
    );
    Ok(())
}
