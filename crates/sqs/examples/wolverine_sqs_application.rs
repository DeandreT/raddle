//! Two independent PutReading originals on preprovisioned local Standard SQS queues.
//! Stdin barriers allow a fixture to observe custody without taking a receipt.

use std::collections::BTreeMap;
use std::error::Error;
use std::io::{self, Write};
use std::sync::Arc;
use std::sync::mpsc;
use std::time::Duration;

use aws_sdk_sqs::config::{Credentials, Region};
use aws_sdk_sqs::types::QueueAttributeName;
use chrono::Utc;
use raddle::wire::{Envelope, WireMessage};
use raddle::{Request, RuntimeBuilder, transport::TransportError};
use raddle_messaging::{
    BusBuilder, BusError, InvokeError, LocalQueue, MessageContext, ObservedOperation, QueueError,
    QueueMode, QueueSettings, ReplyHubInvoker, TrustedOrigin,
};
use raddle_serialization::wolverine::{
    ReplyUriAllowlist, WolverineAliasRegistry, WolverineEndpointBinding, WolverineLimits,
};
use raddle_serialization::{EndpointCodecs, Limits, Registry};
use raddle_sqs::wolverine::{WolverineSqsCodec, WolverineSqsEnvelopeMapper};
use raddle_sqs::{Publisher, QueueName, ReceiveSettings, Receiver, Route, Timing, Topology};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use url::Url;
use uuid::Uuid;

const REMOTE: &str = "to-wolverine";
const LOCAL: &str = "from-wolverine";

#[derive(Clone, Serialize, Deserialize)]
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

#[derive(Serialize, Deserialize)]
struct ReadingReceipt {
    accepted: bool,
}
impl WireMessage for ReadingReceipt {
    const NAME: &'static str = "interop.reading-receipt";
    const VERSION: u32 = 1;
}

fn mapper() -> Result<Arc<WolverineSqsEnvelopeMapper>, Box<dyn Error>> {
    let mut registry = Registry::default();
    registry.json::<PutReading>()?;
    let mut aliases = WolverineAliasRegistry::default();
    aliases.register_identity::<PutReading>(PutReading::NAME, PutReading::VERSION)?;
    let binding = WolverineEndpointBinding::new(
        Arc::new(aliases),
        Arc::new(EndpointCodecs::new(Arc::new(registry), Limits::default())?),
        WolverineLimits::default(),
        Arc::new(ReplyUriAllowlist::new()),
    )?;
    Ok(Arc::new(WolverineSqsEnvelopeMapper::new(
        WolverineSqsCodec::new(Arc::new(binding)),
    )))
}

fn barrier(event: Value, expected: &str) -> Result<(), Box<dyn Error>> {
    println!("{event}");
    io::stdout().flush()?;
    let mut line = String::new();
    io::stdin().read_line(&mut line)?;
    if line.trim_end() != expected {
        return Err("unexpected fixture command".into());
    }
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [endpoint, inbound, outbound] = args.as_slice() else {
        return Err("usage: wolverine_sqs_application FLOCI_URL INBOUND OUTBOUND".into());
    };
    let url = Url::parse(endpoint)?;
    let inbound = QueueName::new(inbound.as_str())?;
    let outbound = QueueName::new(outbound.as_str())?;
    if url.scheme() != "http"
        || url.host_str() != Some("127.0.0.1")
        || inbound == outbound
        || inbound.is_fifo()
        || outbound.is_fifo()
    {
        return Err("expected two distinct local Standard queues".into());
    }
    let client = aws_sdk_sqs::Client::from_conf(
        aws_sdk_sqs::Config::builder()
            .behavior_version_latest()
            .region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new("ignore", "ignore", None, None, "floci"))
            .endpoint_url(endpoint)
            .build(),
    );
    let topology = Topology::new(client.clone(), Timing::default());
    let mapper = mapper()?;
    let destination = topology.resolve(&outbound, None).await?;
    let publisher = || {
        Publisher::new(
            client.clone(),
            BTreeMap::from([(
                REMOTE.to_owned(),
                Route::new(destination.clone()).mapper(mapper.clone()),
            )]),
            Timing::default(),
        )
    };
    let invoker = Arc::new(ReplyHubInvoker::new(
        publisher()?,
        1,
        "replies",
        [(REMOTE.to_owned(), "stock".to_owned())],
    )?);
    let outbound_publisher = publisher()?;
    let mut receiver = Receiver::new(
        client,
        topology.resolve(&inbound, None).await?,
        ReceiveSettings {
            wait_seconds: 10,
            visibility_seconds: 90,
            batch_size: 1,
            max_in_flight: 1,
            delete_batch_size: 1,
            ..ReceiveSettings::default()
        },
    )?
    .mapper(mapper);

    let (queue, _runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    })?;
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.remote(REMOTE, outbound_publisher)?;
    builder.remote_invoker(invoker.clone(), true);
    builder.route::<PutReading>(REMOTE)?;
    builder.local(LOCAL, queue.clone())?;
    builder.handle(LOCAL, |reading: PutReading, context| async move {
        if reading.sensor != "clr-original" || reading.sequence != 41 || reading.note != "München λ"
        {
            return Err(QueueError::Handler);
        }
        println!(
            "{}",
            json!({"stage":"handler","id":context.envelope().id(),"payload":reading})
        );
        Ok(())
    })?;
    let (tx, outcomes) = mpsc::channel();
    for endpoint in [REMOTE, LOCAL] {
        let tx = tx.clone();
        builder.wire_tap(endpoint, move |event| {
            let _ = tx.send(event);
        })?;
    }
    let bus = builder.build();
    let origin = TrustedOrigin::authenticated("sqs-fixture", LOCAL, None)?;
    let ingress = bus.receiving_endpoint(LOCAL, origin.clone())?;
    ingress.require_inline_handler::<PutReading>()?;
    let original = PutReading {
        sensor: "rust-original".into(),
        sequence: 42,
        note: "東京 雪".into(),
    };
    let rejected = bus.invoke(original.clone(), origin.clone()).await;
    if !matches!(
        rejected,
        Err(InvokeError::Bus(BusError::Transport(
            TransportError::Rejected
        )))
    ) || invoker.pending()? != 0
    {
        return Err("one-way RPC was not rejected cleanly".into());
    }
    let keys = [
        QueueAttributeName::ApproximateNumberOfMessages,
        QueueAttributeName::ApproximateNumberOfMessagesNotVisible,
        QueueAttributeName::ApproximateNumberOfMessagesDelayed,
    ];
    let counts = topology.attributes(&destination, keys.to_vec()).await?;
    if keys
        .iter()
        .any(|key| counts.get(key).map(String::as_str) != Some("0"))
    {
        return Err("expected no broker work after RPC refusal".into());
    }
    barrier(
        json!({"stage":"ready","rpc":"Transport(Rejected)","pending":invoker.pending()?,"counts":keys.map(|key|counts[&key].clone())}),
        "go",
    )?;
    let correlation = Uuid::new_v4();
    let parent = Uuid::new_v4();
    let envelope = Envelope::encode(&original)?.correlated(correlation, parent)?;
    let original_id = envelope.id();
    bus.dispatch(MessageContext::new(origin, envelope, Utc::now()), true)
        .await?;
    let sent = outcomes.try_recv()?;
    if sent.operation != ObservedOperation::Publish
        || !sent.succeeded
        || sent.message_id != original_id
        || outcomes.try_recv().is_ok()
    {
        return Err("no confirmed PutReading publication".into());
    }
    println!(
        "{}",
        json!({"stage":"sent","id":sent.message_id,"payload":original,"correlation":correlation,"parent":parent})
    );
    let mut deliveries =
        tokio::time::timeout(Duration::from_secs(20), receiver.receive()).await??;
    let [delivery] = deliveries.as_mut_slice() else {
        return Err("expected one held Standard delivery".into());
    };
    let envelope = delivery.envelope()?.clone();
    let id = envelope.id();
    let native = delivery.message_id().ok_or("missing SQS ID")?.to_owned();
    if id == sent.message_id || delivery.completed() {
        return Err("expected a distinct unsettled original".into());
    }
    barrier(json!({"stage":"held","id":id,"native":native}), "handle")?;
    ingress.dispatch(envelope).await?;
    let handled = outcomes.try_recv()?;
    if handled.operation != ObservedOperation::Handle
        || !handled.succeeded
        || handled.message_id != id
        || delivery.completed()
    {
        return Err("typed handler did not succeed under the original receipt".into());
    }
    barrier(json!({"stage":"handled","id":id,"native":native}), "settle")?;
    receiver.complete(delivery).await?;
    if !delivery.completed() || delivery.message_id() != Some(native.as_str()) {
        return Err("no positive DeleteMessage outcome for the original".into());
    }
    barrier(json!({"stage":"deleted","id":id,"native":native}), "stop")?;
    let snapshot = queue.snapshot();
    if snapshot.active != 0 || snapshot.completed != 1 || snapshot.failed != 0 {
        return Err("typed handler did not drain cleanly".into());
    }
    println!("{}", json!({"stage":"drained"}));
    Ok(())
}
