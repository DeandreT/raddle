//! Two independent typed sends. The controller only observes the broker and
//! releases the handler and settlement barriers.
use std::error::Error;
use std::io::{self, Write};
use std::sync::Arc;
use std::time::Duration;

use raddle::RuntimeBuilder;
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, WireMessage};
use raddle_messaging::{
    BusBuilder, BusError, Cancellation, InvokeError, LocalQueue, MessageContext, QueueError,
    QueueMode, QueueSettings, ReplyHubInvoker, TrustedOrigin,
};
use raddle_rabbitmq::wolverine::{
    WolverinePublisher, WolverineRabbitMqCodec, WolverineRabbitMqPeer, normalize_wolverine_amqp_uri,
};
use raddle_rabbitmq::{Connection, Queue, Route, Topology};
use raddle_serialization::wolverine::{
    ReplyUriAllowlist, WolverineAliasRegistry, WolverineDecoded, WolverineEndpointBinding,
    WolverineLimits,
};
use raddle_serialization::{EndpointCodecs, Limits, Registry};
use serde::{Deserialize, Serialize};
use serde_json::json;
use uuid::Uuid;

#[derive(Clone, Serialize, Deserialize)]
struct PutReading {
    sensor: String,
    sequence: u32,
    note: Option<String>,
}

impl WireMessage for PutReading {
    const NAME: &'static str = "interop.put-reading";
    const VERSION: u32 = 1;
}

#[derive(Serialize, Deserialize)]
struct ReadingReceipt {
    sensor: String,
    sequence: u32,
    accepted: bool,
}

impl WireMessage for ReadingReceipt {
    const NAME: &'static str = "interop.reading-receipt";
    const VERSION: u32 = 1;
}

impl raddle::Request for PutReading {
    type Reply = ReadingReceipt;
    type Error = std::convert::Infallible;
}

struct Args {
    inbound: String,
    outbound: String,
    timeout_seconds: u64,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let mut flags = std::env::args().skip(1);
    let mut uri = None;
    let mut inbound = None;
    let mut outbound = None;
    let mut timeout_seconds = 60;
    while let Some(flag) = flags.next() {
        let value = flags.next().ok_or("missing argument value")?;
        match flag.as_str() {
            "--mode" if value == "application" => (),
            "--broker-uri" => uri = Some(normalize_wolverine_amqp_uri(&value)),
            "--inbound" => inbound = Some(value),
            "--outbound" => outbound = Some(value),
            "--timeout-seconds" => timeout_seconds = value.parse()?,
            _ => return Err(format!("unexpected option: {flag}").into()),
        }
    }
    let args = Args {
        inbound: inbound.ok_or("missing --inbound")?,
        outbound: outbound.ok_or("missing --outbound")?,
        timeout_seconds,
    };
    let mut registry = Registry::default();
    registry.json::<PutReading>()?;
    let mut aliases = WolverineAliasRegistry::default();
    aliases.register_identity::<PutReading>(PutReading::NAME, PutReading::VERSION)?;
    let mut binding = WolverineEndpointBinding::new(
        Arc::new(aliases),
        Arc::new(EndpointCodecs::new(Arc::new(registry), Limits::default())?),
        WolverineLimits::default(),
        Arc::new(ReplyUriAllowlist::new()),
    )?;
    for marker in RPC_HEADERS {
        binding = binding.with_allowlisted_native_header(marker)?;
    }
    let peer = WolverineRabbitMqPeer::new(WolverineRabbitMqCodec::new(Arc::new(binding)));
    run(&args, &uri.ok_or("missing --broker-uri")?, &peer).await
}

const RPC_HEADERS: [&str; 3] = [
    "raddle-reply-to",
    "raddle-request-token",
    "raddle-reply-mode",
];

fn command(expected: &str) -> io::Result<()> {
    io::stdout().flush()?;
    let mut line = String::new();
    io::stdin().read_line(&mut line)?;
    if line.trim_end() != expected {
        return Err(io::Error::other("unexpected application command"));
    }
    Ok(())
}

async fn run(args: &Args, uri: &str, peer: &WolverineRabbitMqPeer) -> Result<(), Box<dyn Error>> {
    let address = url::Url::parse(uri)?;
    if address.scheme() != "amqp"
        || address.host_str() != Some("127.0.0.1")
        || address.port().is_none()
        || args.inbound == args.outbound
    {
        return Err("expected a loopback AMQP fixture and distinct queues".into());
    }
    let connection = Connection::connect(uri).await?;
    let queues = [&args.inbound, &args.outbound].map(|name| Queue {
        name: name.clone(),
        durable: true,
    });
    connection
        .declare_topology(&Topology::new([], queues, [])?)
        .await?;
    let publisher = Arc::new(
        connection
            .publisher([Route {
                alias: "outbound".into(),
                exchange: String::new(),
                routing_key: args.outbound.clone(),
            }])
            .await?,
    );
    let mut receiver = connection.receiver(&args.inbound, 1).await?;
    let mut app = BusBuilder::new(RuntimeBuilder::default().build());
    let adapter = || WolverinePublisher::new(publisher.clone(), peer.codec().clone());
    app.remote("outbound", adapter())?;
    app.route::<PutReading>("outbound")?;
    let hub = Arc::new(ReplyHubInvoker::new(
        adapter(),
        1,
        "replies",
        [("outbound".into(), "stock".into())],
    )?);
    app.remote_invoker(hub.clone(), true);
    let reading = PutReading {
        sensor: "rust-original".into(),
        sequence: 42,
        note: Some("東京 雪".into()),
    };
    let sent = reading.clone();
    let correlation = Uuid::new_v4();
    let parent = Uuid::new_v4();
    let original = Envelope::encode(&reading)?.correlated(correlation, parent)?;
    let original_id = original.id();
    app.wire_tap("outbound", move |event| {
        if event.succeeded {
            assert_eq!(event.message_id, original_id);
            println!(
                "{}",
                json!({"stage":"sent","id":event.message_id,"payload":sent,"correlation":correlation,"parent":parent})
            );
        }
    })?;
    let (queue, _) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    })?;
    app.local("ingress", queue)?;
    let (record, readings) = std::sync::mpsc::sync_channel(1);
    app.handle::<PutReading, _, _>("ingress", move |reading, context| {
        let record = record.clone();
        async move {
            command("continue").map_err(|_| QueueError::Handler)?;
            record
                .try_send((context.envelope().id(), reading))
                .map_err(|_| QueueError::Handler)
        }
    })?;
    let app = app.build();
    let origin = TrustedOrigin::authenticated("tenant-a", "rabbit-fixture", None)?;
    let ingress = app.bind_inline_ingress("ingress", origin.clone())?;
    for marker in RPC_HEADERS {
        let marked = original
            .clone()
            .with_header(marker.into(), "present".into())?;
        assert_eq!(
            adapter()
                .publish_scoped("outbound", Some(origin.tenant()), &marked)
                .await,
            Err(TransportError::Rejected)
        );
    }
    assert!(matches!(
        app.invoke(reading, origin.clone()).await,
        Err(InvokeError::Bus(BusError::Transport(
            TransportError::Rejected
        )))
    ));
    let pending = hub.pending()?;
    assert_eq!(pending, 0);
    drop(hub);
    println!(
        "{}",
        json!({"stage":"ready","rpc":"rejected","markers":RPC_HEADERS,"pending":pending})
    );
    command("go")?;
    app.dispatch(
        MessageContext::new(origin, original, chrono::Utc::now()),
        true,
    )
    .await?;

    let mut delivery = peer
        .receive_one(
            &mut receiver,
            Duration::from_secs(args.timeout_seconds),
            None,
        )
        .await?
        .ok_or("no Wolverine delivery")?
        .map_err(|(_, error)| error)?;
    let WolverineDecoded::Message(message) = delivery.decoded else {
        return Err("expected an application message".into());
    };
    let id = message.envelope.id();
    let (_, properties) = delivery.held.native_interop()?;
    let native = Uuid::parse_str(
        properties
            .message_id()
            .as_ref()
            .ok_or("missing AMQP id")?
            .as_str(),
    )?;
    let queue = delivery.held.source_queue().to_owned();
    if native != id || id.is_nil() || queue != args.inbound {
        return Err("RabbitMQ delivery identity mismatch".into());
    }
    let boundary = |stage: &str| {
        println!(
            "{}",
            json!({"stage":stage,"id":id,"messageId":native,"queue":queue})
        );
    };
    boundary("beforeHandler");
    ingress
        .dispatch(message.envelope, &Cancellation::new())
        .await?;
    let (handled, payload) = readings.try_recv()?;
    if handled != id {
        return Err("handler received a different original".into());
    }
    println!(
        "{}",
        json!({"stage":"handler","id":handled,"payload":payload})
    );
    boundary("beforeSettle");
    command("continue")?;
    delivery.held.complete().await?;
    boundary("settled");
    command("stop")?;
    drop(ingress);
    drop(app);
    receiver.close().await?;
    Arc::try_unwrap(publisher)
        .map_err(|_| "application still holds publisher")?
        .close()
        .await?;
    connection.close().await?;
    println!("{}", json!({"stage":"drained"}));
    Ok(())
}
