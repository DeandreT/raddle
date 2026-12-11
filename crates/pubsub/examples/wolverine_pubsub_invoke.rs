//! Loopback-only peer for ordinary typed invocation against Wolverine 6.62.0.

use std::io::{self, Write};
use std::net::{Ipv4Addr, SocketAddrV4};
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use raddle::wire::{Envelope, WireMessage};
use raddle::{Request, RuntimeBuilder};
use raddle_messaging::{BusBuilder, InvokeOptions, MessageContext, TrustedOrigin};
use raddle_pubsub::wolverine::{
    WolverinePubSubCodec, WolverinePubSubInvoker, WolverinePubSubPeer, WolverinePubSubResponder,
};
use raddle_pubsub::{
    Channel, Endpoint, Provision, Publisher, PubsubTransport, PullDefinition, Topology,
};
use raddle_serialization::wolverine::{
    ReplyUriAllowlist, ReplyUriPrefix, WolverineAliasRegistry, WolverineDecoded,
    WolverineEndpointBinding, WolverineLimits,
};
use raddle_serialization::{EndpointCodecs, Limits, Registry};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::watch;
use uuid::Uuid;

const TENANT: &str = "interop";
const ROUTE: &str = "put-reading";
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
struct PutReading {
    sensor: String,
    sequence: u32,
    note: String,
}

impl WireMessage for PutReading {
    const NAME: &'static str = "interop.put-reading";
    const VERSION: u32 = 1;
}

impl Request for PutReading {
    type Reply = ReadingReceipt;
    type Error = io::Error;
}

#[derive(Debug, Eq, PartialEq, Deserialize, Serialize)]
struct ReadingReceipt {
    sensor: String,
    sequence: u32,
    accepted: bool,
}

impl WireMessage for ReadingReceipt {
    const NAME: &'static str = "interop.reading-receipt";
    const VERSION: u32 = 1;
}

fn receipt(request: &PutReading) -> ReadingReceipt {
    ReadingReceipt {
        sensor: request.sensor.clone(),
        sequence: request.sequence,
        accepted: true,
    }
}

fn codec(project: &str) -> Result<WolverinePubSubCodec> {
    let mut registry = Registry::default();
    registry.json::<PutReading>()?;
    registry.json::<ReadingReceipt>()?;
    let codecs = Arc::new(EndpointCodecs::new(Arc::new(registry), Limits::default())?);
    let mut aliases = WolverineAliasRegistry::default();
    aliases.register_identity::<PutReading>(PutReading::NAME, 1)?;
    aliases.register_identity::<ReadingReceipt>(ReadingReceipt::NAME, 1)?;
    let mut allowlist = ReplyUriAllowlist::new();
    allowlist.allow_prefix(ReplyUriPrefix::PubSubTopic {
        project: project.to_owned(),
        topic_prefix: "wlvrn.responses.".to_owned(),
    })?;
    let binding = WolverineEndpointBinding::new(
        Arc::new(aliases),
        codecs,
        WolverineLimits::default(),
        Arc::new(allowlist),
    )?;
    Ok(WolverinePubSubCodec::new(Arc::new(binding)))
}

fn pull_definition<'a>(topic: &'a str, subscription: &'a str) -> PullDefinition<'a> {
    PullDefinition {
        name: subscription,
        topic,
        ack_deadline_seconds: 10,
        ordering: false,
        filter: None,
        dead_letters: None,
    }
}

async fn command(expected: &str) -> Result<()> {
    let line = tokio::task::spawn_blocking(|| {
        let mut line = String::new();
        io::stdin().read_line(&mut line)?;
        Ok::<_, io::Error>(line)
    })
    .await??;
    if line.trim_end() != expected {
        return Err(format!("expected {expected} on stdin").into());
    }
    Ok(())
}

fn log(event: Value) -> io::Result<()> {
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "{event}")?;
    stdout.flush()
}

async fn invoke(
    channel: Channel,
    project: &str,
    topic: &str,
    suffix: &str,
    original: PutReading,
    correlation: Uuid,
) -> Result<()> {
    let topology = Topology::new_unauthenticated_interop(channel.clone(), project, "replies")?;
    let request = WolverinePubSubCodec::topic_resource(project, topic)?;
    let publisher = Publisher::new_unauthenticated_interop(channel, &request, TENANT)?;
    let routes = PubsubTransport::new([(ROUTE.to_owned(), publisher)])?;
    let response_topic = topology.topic(suffix, Provision::Owned).await?;
    let response_name = format!("replies-{suffix}");
    let response_subscription = topology
        .pull_subscription(pull_definition(&response_topic, suffix), Provision::Owned)
        .await?;
    let (mut invoker, listener) = WolverinePubSubInvoker::bind(
        &topology,
        pull_definition(&response_topic, &response_name),
        codec(project)?,
        routes.clone(),
        TENANT,
        8,
    )
    .await?;
    invoker.register::<PutReading>()?;
    let invoker = Arc::new(invoker);
    let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
    bus.remote(ROUTE, routes)?;
    bus.route::<PutReading>(ROUTE)?;
    bus.remote_invoker(invoker.clone(), true);
    let bus = bus.build();

    let (shutdown, stop) = watch::channel(false);
    let listener = tokio::spawn(listener.run(stop));
    let exercise = async {
        log(json!({
            "event": "host_started", "role": "invoke", "project": project, "topic": topic,
            "reply_uri": invoker.reply_uri(), "response_topic": response_topic,
            "response_subscription": response_subscription,
        }))?;
        command("invoke").await?;
        let envelope = Envelope::encode(&original)?.correlated(correlation, Uuid::new_v4())?;
        let origin = TrustedOrigin::authenticated(TENANT, "rust-app", None)?;
        let context = MessageContext::new(origin, envelope, Utc::now());
        let options = InvokeOptions {
            remote_timeout: Duration::from_secs(25),
            ..Default::default()
        };
        let returned = bus
            .invoke_context(original.clone(), context, options)
            .await?;
        if returned != receipt(&original) || invoker.pending()? != 0 {
            return Err("typed reply or waiter count did not match".into());
        }
        log(json!({
            "event": "invoke_completed", "correlation_id": correlation, "original": original,
            "returned": returned,
        }))?;
        command("stop").await
    }
    .await;
    let _ = shutdown.send(true);
    let stopped = listener.await?;
    exercise?;
    stopped?;
    log(json!({"event": "host_stopped", "role": "invoke"}))?;
    Ok(())
}

async fn respond(
    channel: Channel,
    project: &str,
    topic: &str,
    suffix: &str,
    expected: PutReading,
    correlation: Uuid,
) -> Result<()> {
    let topology = Topology::new_unauthenticated_interop(channel.clone(), project, "typed")?;
    let request_topic = topology.topic(suffix, Provision::Owned).await?;
    let subscription = topology
        .pull_subscription(pull_definition(&request_topic, suffix), Provision::Owned)
        .await?;
    let codec = codec(project)?;
    let mut peer = WolverinePubSubPeer::new(channel, &subscription, None, codec.clone())?;
    let mut runtime = RuntimeBuilder::default();
    runtime.handle(move |original: PutReading| {
        let expected = expected.clone();
        async move {
            if original != expected {
                return Err(io::Error::other(
                    "handler received unexpected typed request",
                ));
            }
            let returned = receipt(&original);
            log(json!({"event": "handler_return", "original": original, "returned": returned}))?;
            Ok(returned)
        }
    })?;
    let mut responder = WolverinePubSubResponder::new(runtime.build(), topology, codec, TENANT)?;
    responder.register::<PutReading>()?;
    log(json!({
        "event": "host_started", "role": "respond", "project": project, "topic": topic,
        "request_topic": request_topic, "request_subscription": subscription,
    }))?;

    let correlation = correlation.to_string();
    let delivery = tokio::time::timeout(Duration::from_secs(90), async {
        loop {
            if let Some(delivery) = peer.pull_once(1).await?.pop() {
                break Ok::<_, raddle_pubsub::wolverine::PeerError>(delivery);
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await??;
    let [decoded @ WolverineDecoded::Message(message)] = delivery.decoded.as_slice() else {
        return Err("expected a single ordinary typed request".into());
    };
    if message.metadata.correlation_id.as_deref() != Some(correlation.as_str()) {
        return Err("received unexpected correlation".into());
    }
    let published = responder.respond(decoded).await?;
    log(json!({
        "event": "handler_reply_confirmed",
        "envelope_id": message.envelope.id(), "correlation_id": correlation,
        "conversation_id": message.metadata.conversation_id,
        "reply_uri": message.metadata.reply_uri, "request_provider_id": delivery.message_id,
        "reply_provider_id": published,
    }))?;
    peer.acknowledge(vec![delivery.ack_id])
        .await
        .map_err(|code| format!("request settlement failed: {code}"))?;
    command("stop").await?;
    log(json!({"event": "host_stopped", "role": "respond"}))?;
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [
        role,
        address,
        project,
        topic,
        sensor,
        sequence,
        note,
        correlation,
    ] = args.as_slice()
    else {
        return Err("use invoke|respond 127.0.0.1:PORT PROJECT typed-TOPIC SENSOR SEQUENCE NOTE CORRELATION-GUID".into());
    };
    let address: SocketAddrV4 = address.parse()?;
    if *address.ip() != Ipv4Addr::LOCALHOST || address.port() == 0 {
        return Err("this peer only uses a numeric loopback v1 endpoint".into());
    }
    let suffix = topic
        .strip_prefix("typed-")
        .ok_or("use a typed-<nonce> topic")?;
    let correlation: Uuid = correlation.parse()?;
    if correlation.is_nil() {
        return Err("correlation must be non-nil".into());
    }
    let original = PutReading {
        sensor: sensor.clone(),
        sequence: sequence.parse()?,
        note: note.clone(),
    };
    let channel = Endpoint::from_shared(format!("http://{address}"))?
        .connect_timeout(Duration::from_secs(3))
        .connect()
        .await?;
    match role.as_str() {
        "invoke" => invoke(channel, project, topic, suffix, original, correlation).await,
        "respond" => respond(channel, project, topic, suffix, original, correlation).await,
        _ => Err("expected invoke or respond".into()),
    }
}
