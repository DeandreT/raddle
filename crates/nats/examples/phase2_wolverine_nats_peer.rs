//! Phase 2 Wolverine V6.62.0 bidirectional NATS 2.14.7 Core & JetStream peer CLI.
//!
//! Invoked by `runners/run-tier1-brokers.sh` (`--profile nats-jetstream --broker-uri
//! <nats://127.0.0.1:port> --tenant <tenant>`) or standalone (`--mode verify|send|receive`).
//! Core `--mode request` supplies a correlation ID; `respond` uses the delivered request.
//! JetStream `--mode application` uses two independent typed messages.

#[path = "jetstream/application.rs"]
mod application;

use std::convert::Infallible;
use std::io::{self, Write};
use std::sync::Arc;
use std::time::{Duration, Instant};

use raddle::wire::{Envelope, WireMessage};
use raddle::{ExecutionContext, Request, RuntimeBuilder};
use raddle_nats::wolverine::{
    WolverineJetStreamIdentityScope, WolverineNatsCodec, WolverineNatsPeer,
};
use raddle_nats::{
    Bounds, ConnectOptions, ConsumerConfig, Core, CoreMessage, CoreReceiver, DeliverPolicy,
    JetStream, Provision, Route, Source,
};
use raddle_serialization::wolverine::uri::ReplyUriPrefix;
use raddle_serialization::wolverine::{
    ReplyUriAllowlist, WolverineAliasRegistry, WolverineDecoded, WolverineEndpointBinding,
    WolverineEnvelope, WolverineLimits, WolverineMetadata,
};
use raddle_serialization::{EndpointCodecs, Limits, Registry};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

const READING_RECEIPT_ALIAS: &str = "interop.reading-receipt.V1";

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

struct CoreReading {
    original_id: String,
    reading: PutReading,
}

struct HandledReading {
    original_id: String,
    execution_id: String,
    reading: PutReading,
    receipt: ReadingReceipt,
}

impl Request for CoreReading {
    type Reply = HandledReading;
    type Error = Infallible;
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
    profile: String,
    mode: String,
    broker_uri: String,
    tenant: String,
    stream: String,
    inbound: String,
    outbound: String,
    consumer: String,
    sensor: String,
    sequence: u32,
    note: String,
    correlation_id: Option<String>,
    timeout_seconds: u64,
}

fn parse_args() -> Result<Args, Box<dyn std::error::Error>> {
    let mut args = Args {
        profile: "nats-jetstream".to_owned(),
        mode: "verify".to_owned(),
        broker_uri: String::new(),
        tenant: "tenant-a".to_owned(),
        stream: "INTEROP".to_owned(),
        inbound: "interop.js.out".to_owned(),
        outbound: "interop.js.rust-out".to_owned(),
        consumer: "raddle-phase2-nats".to_owned(),
        sensor: "sensor-7".to_owned(),
        sequence: 42,
        note: "München 🌐".to_owned(),
        correlation_id: None,
        timeout_seconds: 15,
    };

    let mut iter = std::env::args().skip(1);
    while let Some(flag) = iter.next() {
        match flag.as_str() {
            "--profile" => {
                let value = iter.next().ok_or("--profile requires a value")?;
                match value.as_str() {
                    "nats-jetstream" | "nats-js" | "jetstream" => {
                        args.profile = "nats-jetstream".to_owned();
                    }
                    "nats-core" | "nats" => {
                        args.profile = "nats-core".to_owned();
                    }
                    other => {
                        return Err(format!("unsupported profile for NATS peer: {other}").into());
                    }
                }
            }
            "--mode" => args.mode = iter.next().ok_or("--mode requires a value")?,
            "--broker-uri" => {
                args.broker_uri = iter.next().ok_or("--broker-uri requires a value")?;
            }
            "--tenant" => args.tenant = iter.next().ok_or("--tenant requires a value")?,
            "--stream" => args.stream = iter.next().ok_or("--stream requires a value")?,
            "--inbound" => args.inbound = iter.next().ok_or("--inbound requires a value")?,
            "--outbound" => args.outbound = iter.next().ok_or("--outbound requires a value")?,
            "--consumer" => args.consumer = iter.next().ok_or("--consumer requires a value")?,
            "--sensor" => args.sensor = iter.next().ok_or("--sensor requires a value")?,
            "--sequence" => {
                let raw = iter.next().ok_or("--sequence requires a value")?;
                args.sequence = raw.parse()?;
            }
            "--note" => args.note = iter.next().ok_or("--note requires a value")?,
            "--correlation-id" => {
                args.correlation_id = Some(iter.next().ok_or("--correlation-id requires a value")?);
            }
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
    if matches!(args.mode.as_str(), "request" | "respond") && args.profile != "nats-core" {
        return Err("request and respond require --profile nats-core".into());
    }
    Ok(args)
}

fn build_peer(args: &Args) -> Result<WolverineNatsPeer, Box<dyn std::error::Error>> {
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
    allowlist.allow_prefix(ReplyUriPrefix::NatsSubject {
        protocol: "nats".to_owned(),
        prefix: "wolverine.response.".to_owned(),
    })?;

    let mut binding = WolverineEndpointBinding::new(
        Arc::new(aliases),
        codecs,
        WolverineLimits::default(),
        Arc::new(allowlist),
    )?;
    if args.mode == "application" {
        for marker in application::RPC_HEADERS {
            binding = binding.with_allowlisted_native_header(marker)?;
        }
    }
    let scope = WolverineJetStreamIdentityScope {
        transport: "nats".to_owned(),
        tenant_id: Some(args.tenant.clone()),
        stream: args.stream.clone(),
        stream_created_utc_ticks: 0,
        consumer: args.consumer.clone(),
    };
    Ok(WolverineNatsPeer::new(
        WolverineNatsCodec::new(Arc::new(binding)),
        Some(scope),
    ))
}

async fn receive_core_message(
    peer: &WolverineNatsPeer,
    receiver: &mut CoreReceiver,
    timeout: Duration,
) -> Result<(CoreMessage, WolverineEnvelope), Box<dyn std::error::Error>> {
    let (message, decoded) = peer
        .receive_core(receiver, timeout)
        .await?
        .ok_or("timed out waiting for the Core NATS message")?
        .map_err(|(_, error)| error)?;
    let WolverineDecoded::Message(decoded) = decoded else {
        return Err(format!("expected a typed Core NATS message, got {decoded:?}").into());
    };
    if decoded.metadata.id != Some(decoded.envelope.id()) || decoded.envelope.id().is_nil() {
        return Err("Core NATS message did not carry its original Wolverine ID".into());
    }
    Ok((message, decoded))
}

async fn core_request_reply(
    peer: &WolverineNatsPeer,
    core: &Core,
    args: &Args,
    timeout: Duration,
) -> Result<Value, Box<dyn std::error::Error>> {
    let source = Source {
        client: "raddle-phase2".to_owned(),
        tenant: args.tenant.clone(),
        endpoint: "nats-core-peer".to_owned(),
    };

    if args.mode == "request" {
        let correlation = args
            .correlation_id
            .as_deref()
            .filter(|value| !value.is_empty())
            .ok_or("Core request/reply requires --correlation-id")?;
        let reading = PutReading {
            sensor: args.sensor.clone(),
            sequence: args.sequence,
            note: Some(args.note.clone()),
        };
        let receipt = ReadingReceipt {
            sensor: reading.sensor.clone(),
            sequence: reading.sequence,
            accepted: true,
        };
        let request = Envelope::encode(&reading)?;
        let id = request.id();
        let reply_subject = format!("wolverine.response.raddle-peer.{}", id.simple());
        // Core has no backlog. Subscribe and flush before sending the request.
        let mut replies = core.subscribe(&reply_subject, None, source).await?;
        let metadata = WolverineMetadata {
            source: Some("raddle://nats-core-peer".to_owned()),
            correlation_id: Some(correlation.to_owned()),
            reply_requested: Some(READING_RECEIPT_ALIAS.to_owned()),
            ..WolverineMetadata::default()
        };
        peer.send_core(core, "outbound", &request, &metadata, Some(&reply_subject))
            .await?;
        let (message, response) = receive_core_message(peer, &mut replies, timeout).await?;
        let actual = response.envelope.decode::<ReadingReceipt>()?;
        if message.subject() != reply_subject
            || actual != receipt
            || response.metadata.conversation_id != Some(id)
            || response.metadata.correlation_id.as_deref() != Some(correlation)
            || !response.metadata.is_response
            || response.envelope.id() == id
        {
            return Err("Wolverine's typed reply did not match the Rust Core request".into());
        }
        return Ok(json!({
            "leg": "rust-to-wolverine",
            "request": { "subject": args.outbound, "id": id, "reading": reading, "correlationId": correlation },
            "reply": {
                "subject": message.subject(),
                "id": response.envelope.id(),
                "conversationId": response.metadata.conversation_id,
                "correlationId": response.metadata.correlation_id,
                "isResponse": response.metadata.is_response,
                "receipt": actual,
            },
        }));
    }

    let mut builder = RuntimeBuilder::default();
    builder.handle_with_context(
        |request: CoreReading, context: ExecutionContext| async move {
            let receipt = ReadingReceipt {
                sensor: request.reading.sensor.clone(),
                sequence: request.reading.sequence,
                accepted: true,
            };
            Ok(HandledReading {
                original_id: request.original_id,
                execution_id: context.execution_id().to_string(),
                reading: request.reading,
                receipt,
            })
        },
    )?;
    let runtime = builder.build();

    let mut requests = core.subscribe(&args.inbound, None, source).await?;
    println!("{}", json!({ "ready": true, "subject": args.inbound }));
    io::stdout().flush()?;
    let (message, request) = receive_core_message(peer, &mut requests, timeout).await?;
    let id = request.envelope.id();
    let correlation = request
        .metadata
        .correlation_id
        .as_deref()
        .filter(|value| !value.trim().is_empty())
        .ok_or("Wolverine request did not carry a correlation ID")?;
    let base_subject = request
        .metadata
        .reply_uri
        .as_deref()
        .and_then(|uri| uri.strip_prefix("nats://subject/"))
        .ok_or("Wolverine request did not carry its reply URI")?;
    let reply_subject = peer
        .codec()
        .validate_reply_subject(&request.metadata, message.reply())?;
    if message.subject() != args.inbound
        || request.metadata.reply_requested.as_deref() != Some(READING_RECEIPT_ALIAS)
        || request.metadata.is_response
        || message.reply() != Some(reply_subject.as_str())
        || reply_subject != format!("{base_subject}.{}", id.simple())
    {
        return Err("Wolverine request did not match the expected Core delivery".into());
    }
    let original_id = id.to_string();
    let context = ExecutionContext::new();
    let handled = tokio::time::timeout(
        timeout,
        runtime.invoke_with_context(
            CoreReading {
                original_id: original_id.clone(),
                reading: request.envelope.decode::<PutReading>()?,
            },
            context,
        ),
    )
    .await??;
    if handled.original_id != original_id
        || handled.execution_id != context.execution_id().to_string()
    {
        return Err("typed handler result did not match the received Core request".into());
    }
    let response = Envelope::encode(&handled.receipt)?;
    if response.id().is_nil() || response.id() == id {
        return Err("Core reply must have its own response ID".into());
    }
    // Core NATS sends an application reply on the validated subject; there is no durable ACK.
    peer.respond_core_allowlisted(&message, &request.metadata, id, &response)
        .await?;
    Ok(json!({
        "leg": "wolverine-to-rust",
        "request": {
            "subject": message.subject(),
            "id": id,
            "reading": handled.reading,
            "correlationId": correlation,
            "replyUri": request.metadata.reply_uri,
            "wireReplyTo": message.reply(),
        },
        "handler": {
            "originalId": handled.original_id,
            "executionId": handled.execution_id,
        },
        "reply": {
            "subject": reply_subject,
            "id": response.id(),
            "conversationId": id,
            "correlationId": correlation,
            "isResponse": true,
            "kind": "core-nats-reply",
            "receipt": handled.receipt,
        },
    }))
}

async fn receive_js_reading(
    peer: &WolverineNatsPeer,
    receiver: &mut raddle_nats::Receiver,
    timeout: Duration,
) -> Result<(PutReading, WolverineMetadata, u64), Box<dyn std::error::Error>> {
    let deadline = Instant::now() + timeout;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err("timed out waiting for NATS JetStream Wolverine message".into());
        }
        let step = remaining.min(Duration::from_millis(500));
        let Some(outcome) = peer.receive_jetstream(receiver, step).await? else {
            continue;
        };
        match outcome {
            Ok((mut held, WolverineDecoded::Message(msg))) => {
                let seq = held.position().sequence;
                let reading = msg.envelope.decode::<PutReading>()?;
                held.complete().await?;
                return Ok((reading, msg.metadata, seq));
            }
            Ok((mut held, WolverineDecoded::Control { .. })) => {
                held.complete().await?;
            }
            Ok((_, other)) => {
                return Err(format!("unexpected NATS JetStream disposition: {other:?}").into());
            }
            Err((_, err)) => return Err(format!("NATS Wolverine decode error: {err}").into()),
        }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = parse_args()?;
    let peer = build_peer(&args)?;
    let routes = vec![Route {
        alias: "outbound".to_owned(),
        subject: args.outbound.clone(),
    }];
    if args.mode == "application" {
        return application::run(&args, &peer, routes).await;
    }
    let core = Core::connect(
        &args.broker_uri,
        ConnectOptions::new(),
        routes,
        Bounds::default(),
    )
    .await?;
    let timeout = Duration::from_secs(args.timeout_seconds);

    if matches!(args.mode.as_str(), "request" | "respond") {
        let result = core_request_reply(&peer, &core, &args, timeout).await;
        let closed = core.close().await;
        let proof = result?;
        closed?;
        println!("{proof}");
        return Ok(());
    }

    let mut dotnet_received = Vec::new();
    let mut rust_published = None;

    if args.profile == "nats-core" {
        let reading = PutReading {
            sensor: args.sensor.clone(),
            sequence: args.sequence,
            note: Some(args.note.clone()),
        };
        let envelope = Envelope::encode(&reading)?;
        let meta = WolverineMetadata {
            source: Some("raddle://nats-core-peer".to_owned()),
            correlation_id: Some("raddle-nats-core-1".to_owned()),
            ..WolverineMetadata::default()
        };
        peer.send_core(
            &core,
            "outbound",
            &envelope,
            &meta,
            Some("wolverine.response.raddle-peer"),
        )
        .await?;
        rust_published = Some(serde_json::json!({
            "subject": args.outbound,
            "id": envelope.id().to_string(),
        }));
    } else {
        let js = JetStream::new(core, None)?;
        let source = Source {
            client: "raddle-phase2".to_owned(),
            tenant: args.tenant.clone(),
            endpoint: "nats-peer".to_owned(),
        };

        if matches!(args.mode.as_str(), "verify" | "receive") {
            let consumer_cfg = ConsumerConfig {
                durable_name: Some(args.consumer.clone()),
                filter_subject: args.inbound.clone(),
                deliver_policy: DeliverPolicy::All,
                ack_wait: Duration::from_secs(10),
                max_ack_pending: 16,
                ..ConsumerConfig::default()
            };
            let mut receiver = js
                .receiver(
                    &args.stream,
                    consumer_cfg,
                    Provision::Create,
                    source,
                    Duration::from_secs(60),
                )
                .await?;
            let (reading, meta, seq) = receive_js_reading(&peer, &mut receiver, timeout).await?;
            dotnet_received.push(serde_json::json!({
                "sensor": reading.sensor,
                "sequence": reading.sequence,
                "note": reading.note,
                "streamSequence": seq,
                "id": meta.id.map(|id| id.to_string()),
            }));
        }

        if matches!(args.mode.as_str(), "verify" | "send") {
            let probe = PutReading {
                sensor: args.sensor.clone(),
                sequence: args.sequence + 1,
                note: Some(args.note.clone()),
            };
            let envelope = Envelope::encode(&probe)?;
            let send_meta = WolverineMetadata {
                source: Some("raddle://nats-js-peer".to_owned()),
                correlation_id: Some("raddle-nats-js-1".to_owned()),
                ..WolverineMetadata::default()
            };
            let receipt = peer
                .send_jetstream(
                    &js,
                    "outbound",
                    &envelope,
                    &send_meta,
                    Some("wolverine.response.raddle-peer"),
                )
                .await?;
            rust_published = Some(serde_json::json!({
                "stream": receipt.stream,
                "sequence": receipt.sequence,
                "subject": args.outbound,
                "id": envelope.id().to_string(),
            }));
        }

        if !matches!(args.mode.as_str(), "verify" | "send" | "receive") {
            return Err(format!("unsupported mode: {}", args.mode).into());
        }
    }

    println!(
        "{}",
        serde_json::json!({
            "ok": true,
            "profile": args.profile,
            "mode": args.mode,
            "tenant": args.tenant,
            "stream": args.stream,
            "inbound": args.inbound,
            "outbound": args.outbound,
            "dotnetReceived": dotnet_received,
            "rustPublished": rust_published,
        })
    );
    Ok(())
}
