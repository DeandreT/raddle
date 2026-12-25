//! Keep the original pull delivery until the bound typed handler has completed.
use std::error::Error;
use std::io::{self, Write};
use std::sync::Arc;
use std::time::Duration;

use raddle::RuntimeBuilder;
use raddle::transport::{Transport, TransportError};
use raddle::wire::Envelope;
use raddle_messaging::{
    BusBuilder, BusError, Cancellation, InvokeError, LocalQueue, MessageContext, QueueError,
    QueueMode, QueueSettings, ReplyHubInvoker, TrustedOrigin,
};
use raddle_nats::wolverine::{WolverineNatsPeer, WolverinePublisher};
use raddle_nats::{
    Bounds, ConnectOptions, ConsumerConfig, Core, DeliverPolicy, JetStream, Provision, Route,
    Source,
};
use raddle_serialization::wolverine::WolverineDecoded;
use serde_json::json;
use tokio::sync::Notify;
use uuid::Uuid;

use super::{Args, PutReading, ReadingReceipt};

pub(super) const RPC_HEADERS: [&str; 3] = [
    "raddle-reply-to",
    "raddle-request-token",
    "raddle-reply-mode",
];

impl raddle::Request for PutReading {
    type Reply = ReadingReceipt;
    type Error = std::convert::Infallible;
}

fn command(expected: &str) -> io::Result<()> {
    io::stdout().flush()?;
    let mut line = String::new();
    io::stdin().read_line(&mut line)?;
    if line.trim_end() != expected {
        return Err(io::Error::other("unexpected application command"));
    }
    Ok(())
}

pub(super) async fn run(
    args: &Args,
    peer: &WolverineNatsPeer,
    routes: Vec<Route>,
) -> Result<(), Box<dyn Error>> {
    let uri = url::Url::parse(&args.broker_uri)?;
    if args.profile != "nats-jetstream"
        || uri.scheme() != "nats"
        || uri.host_str() != Some("127.0.0.1")
        || uri.port().is_none()
        || args.inbound == args.outbound
    {
        return Err("expected a loopback JetStream fixture and distinct subjects".into());
    }
    let closed = Arc::new(Notify::new());
    let signal = closed.clone();
    let options = ConnectOptions::new().event_callback(move |event| {
        let signal = signal.clone();
        async move {
            if matches!(event, async_nats::Event::Closed) {
                signal.notify_one();
            }
        }
    });
    let core = Core::connect(&args.broker_uri, options, routes, Bounds::default()).await?;
    let js = JetStream::new(core.clone(), None)?;
    let lease = Duration::from_secs(90);
    let mut receiver = js
        .receiver(
            &args.stream,
            ConsumerConfig {
                durable_name: Some(args.consumer.clone()),
                filter_subject: args.inbound.clone(),
                deliver_policy: DeliverPolicy::All,
                ack_wait: lease,
                max_ack_pending: 1,
                ..ConsumerConfig::default()
            },
            Provision::Create,
            Source {
                client: "raddle-application".into(),
                tenant: args.tenant.clone(),
                endpoint: "ingress".into(),
            },
            lease,
        )
        .await?;
    let mut app = BusBuilder::new(RuntimeBuilder::default().build());
    let adapter = || WolverinePublisher::new(js.clone(), peer.codec().clone());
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
    let origin = TrustedOrigin::authenticated(&args.tenant, "jetstream-fixture", None)?;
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
    drop(js);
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
    let mut held = receiver
        .receive(1, Duration::from_secs(args.timeout_seconds))
        .await?
        .pop()
        .ok_or("no Wolverine delivery")?;
    let WolverineDecoded::Message(message) = peer.codec().decode_held(&held, None, None)? else {
        return Err("expected an application message".into());
    };
    let id = message.envelope.id();
    let pos = held.position().clone();
    let subject = held.subject().to_owned();
    let consumer_sequence = held.consumer_sequence()?;
    if message.metadata.id != Some(id)
        || id.is_nil()
        || pos.stream != args.stream
        || pos.consumer != args.consumer
        || subject != args.inbound
        || pos.attempt != 1
    {
        return Err("JetStream delivery identity mismatch".into());
    }
    let boundary = |stage: &str| {
        println!(
            "{}",
            json!({"stage":stage,"id":id,"stream":pos.stream,"consumer":pos.consumer,
            "subject":subject,"streamSequence":pos.sequence,"consumerSequence":consumer_sequence,
            "attempt":pos.attempt})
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
    held.complete().await?;
    boundary("settled");
    command("stop")?;
    drop(held);
    drop(receiver);
    drop(ingress);
    drop(app);
    core.close().await?;
    tokio::time::timeout(Duration::from_secs(10), closed.notified()).await?;
    println!("{}", json!({"stage":"drained"}));
    Ok(())
}
