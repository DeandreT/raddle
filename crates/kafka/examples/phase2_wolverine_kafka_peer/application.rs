//! Two independent application sends, with broker offset reads around typed dispatch.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::error::Error;
use std::io::{self, Write};
use std::net::{Ipv4Addr, SocketAddrV4};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use raddle::transport::TransportError;
use raddle::wire::Envelope;
use raddle::{Request, RuntimeBuilder};
use raddle_kafka::wolverine::{WolverineKafkaCodec, WolverineKafkaCoordinates, WolverinePublisher};
use raddle_kafka::{
    CommitStrategy, ConsumerSettings, Membership, Publisher, Received, Receiver, Settlement, Topic,
};
use raddle_messaging::{
    BusBuilder, BusError, Cancellation, InvokeError, LocalQueue, MessageBus, MessageContext,
    QueueError, QueueMode, QueueSettings, ReplyHubInvoker, TrustedOrigin,
};
use raddle_serialization::wolverine::WolverineDecoded;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::message::{Headers, Message};
use rdkafka::{ClientConfig, Offset, TopicPartitionList};
use serde_json::json;
use uuid::Uuid;

use super::{Args, PutReading, ReadingReceipt, client_settings};

const OUTBOUND: &str = "kafka-outbound";
const INGRESS: &str = "kafka-ingress";
pub(super) const RPC_MARKERS: [&str; 3] = [
    "raddle-reply-to",
    "raddle-request-token",
    "raddle-reply-mode",
];

impl Request for PutReading {
    type Reply = ReadingReceipt;
    type Error = Infallible;
}

async fn check_one_way(
    app: &MessageBus,
    hub: &ReplyHubInvoker<WolverinePublisher>,
    origin: &TrustedOrigin,
    reading: &PutReading,
    probe: &BaseConsumer,
    topic: &str,
) -> Result<(), Box<dyn Error>> {
    let watermarks = || probe.fetch_watermarks(topic, 0, Duration::from_secs(10));
    if watermarks()? != (0, 0) {
        return Err("outbound topic is not fresh".into());
    }
    // A refusal must be ready on the first poll, not after a reply timeout.
    let result = std::pin::pin!(app.invoke(reading.clone(), origin.clone()))
        .poll(&mut Context::from_waker(Waker::noop()));
    if !matches!(
        result,
        Poll::Ready(Err(InvokeError::Bus(BusError::Transport(
            TransportError::Rejected
        ))))
    ) || hub.pending()? != 0
    {
        return Err("native request was not immediately rejected and drained".into());
    }
    for key in RPC_MARKERS {
        let marked = Envelope::encode(reading)?.with_header(key.into(), "present".into())?;
        let context = MessageContext::new(origin.clone(), marked, chrono::Utc::now());
        if !matches!(
            app.dispatch(context, true).await,
            Err(BusError::Transport(TransportError::Rejected))
        ) {
            return Err(format!("one-way route accepted {key}").into());
        }
    }
    let (low, high) = watermarks()?;
    if (low, high) != (0, 0) {
        return Err("rejected request produced Kafka work".into());
    }
    println!(
        "{}",
        json!({"stage":"rpcRejected","topic":topic,"partition":0,
        "low":low,"high":high,"pending":hub.pending()?,"markers":RPC_MARKERS})
    );
    Ok(())
}

// Manual assignment only: no subscription, offset storage or commits.
fn check_outbound(
    probe: &BaseConsumer,
    topic: &str,
    codec: &WolverineKafkaCodec,
    original: &Envelope,
) -> Result<(), Box<dyn Error>> {
    let mut selection = TopicPartitionList::new();
    selection.add_partition_offset(topic, 0, Offset::Offset(0))?;
    probe.assign(&selection)?;
    let record = probe
        .poll(Duration::from_secs(10))
        .ok_or("missing outbound record")??;
    let headers = record.headers().ok_or("missing outbound headers")?;
    let correlation = original
        .correlation_id()
        .ok_or("missing correlation")?
        .to_string();
    let cause = original
        .causation_id()
        .ok_or("missing causation")?
        .to_string();
    for (name, expected) in [("correlation-id", &correlation), ("parent-id", &cause)] {
        let mut fields = headers.iter().filter(|h| h.key == name);
        if fields.next().and_then(|h| h.value) != Some(expected.as_bytes())
            || fields.next().is_some()
        {
            return Err(format!("missing, mismatched or duplicate Kafka {name}").into());
        }
    }
    let delivery = codec.decode_message(&record.detach(), None)?;
    probe.unassign()?;
    let WolverineDecoded::Message(sent) = delivery.decoded else {
        return Err("not a typed outbound record".into());
    };
    let coords = delivery.coordinates;
    if coords.topic != topic
        || coords.partition != 0
        || coords.offset != 0
        || probe.fetch_watermarks(topic, 0, Duration::from_secs(10))? != (0, 1)
        || sent.envelope.id() != original.id()
        || sent.envelope.decode::<PutReading>()? != original.decode::<PutReading>()?
    {
        return Err("outbound original or correlation mismatch".into());
    }
    println!(
        "{}",
        json!({"stage":"outboundVerified","topic":topic,"partition":0,"offset":0,
        "id":sent.envelope.id(),"correlation-id":correlation,"parent-id":cause})
    );
    Ok(())
}

fn command(expected: &str) -> Result<(), Box<dyn Error>> {
    io::stdout().flush()?;
    let mut line = String::new();
    io::stdin().read_line(&mut line)?;
    if line.trim_end() != expected {
        return Err("unexpected application command".into());
    }
    Ok(())
}

// This separate client never subscribes, stores or commits.
// A successful OffsetFetch with no position is distinct from a failed query.
fn observe(
    probe: &BaseConsumer,
    group: &str,
    coordinates: &WolverineKafkaCoordinates,
    id: Uuid,
    stage: &str,
    expected: Offset,
) -> Result<(), Box<dyn Error>> {
    let topic = &coordinates.topic;
    let partition = coordinates.partition;
    let mut selection = TopicPartitionList::new();
    selection.add_partition(topic, partition);
    let positions = probe.committed_offsets(selection, Duration::from_secs(10))?;
    let position = positions
        .find_partition(topic, partition)
        .ok_or("missing requested partition")?;
    position.error()?;
    let actual = position.offset();
    if actual != expected {
        return Err(format!("{stage}: unexpected group position {actual:?}").into());
    }
    let (low, high) = probe.fetch_watermarks(topic, partition, Duration::from_secs(10))?;
    if (low, high) != (0, 1) || coordinates.offset != 0 || partition != 0 {
        return Err("expected one original on a fresh single-partition topic".into());
    }
    let committed = match actual {
        Offset::Invalid => None,
        Offset::Offset(next) => Some(next),
        _ => return Err("unexpected symbolic position".into()),
    };
    println!(
        "{}",
        json!({
            "stage": stage, "id": id, "group": group, "topic": topic,
            "partition": partition, "offset": coordinates.offset, "low": low, "high": high,
            "committed": committed,
        })
    );
    Ok(())
}

async fn receive(receiver: &mut Receiver, seconds: u64) -> Result<Received, Box<dyn Error>> {
    Ok(tokio::time::timeout(Duration::from_secs(seconds), async {
        loop {
            if let Some(record) = receiver.receive().await? {
                break Ok::<_, raddle_kafka::Error>(record);
            }
        }
    })
    .await??)
}

pub(super) async fn run(args: &Args, codec: WolverineKafkaCodec) -> Result<(), Box<dyn Error>> {
    let broker: SocketAddrV4 = args.broker_uri.parse()?;
    if *broker.ip() != Ipv4Addr::LOCALHOST || broker.port() == 0 || args.inbound == args.outbound {
        return Err("expected loopback Kafka and two distinct fresh topics".into());
    }
    let group = format!("rust-{}", args.inbound);
    let probe: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", &args.broker_uri)
        .set("group.id", &group)
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("allow.auto.create.topics", "false")
        .create()?;
    let connect = async || -> Result<Receiver, Box<dyn Error>> {
        let consumer = ConsumerSettings::try_new(
            &group,
            vec![Topic::try_new(&args.inbound)?],
            Membership::Classic,
            None,
            CommitStrategy::PerMessage,
        )?
        .from_beginning();
        Ok(Receiver::connect(client_settings(&args.broker_uri)?, consumer).await?)
    };
    let mut receiver = connect().await?;
    let routes = BTreeMap::from([(OUTBOUND.to_owned(), Topic::try_new(&args.outbound)?)]);
    let publisher = Arc::new(Publisher::connect(client_settings(&args.broker_uri)?, routes).await?);
    let mut app = BusBuilder::new(RuntimeBuilder::default().build());
    app.remote(
        OUTBOUND,
        WolverinePublisher::new(publisher.clone(), codec.clone()),
    )?;
    app.route::<PutReading>(OUTBOUND)?;
    let hub = Arc::new(ReplyHubInvoker::new(
        WolverinePublisher::new(publisher.clone(), codec.clone()),
        1,
        "kafka-replies",
        [(OUTBOUND.to_owned(), "configured-peer".to_owned())],
    )?);
    app.remote_invoker(hub.clone(), true);
    let outgoing = PutReading {
        sensor: "rust-original".into(),
        sequence: 42,
        note: Some("東京 雪".into()),
    };
    let sent = outgoing.clone();
    app.wire_tap(OUTBOUND, move |event| {
        if event.succeeded {
            println!(
                "{}",
                json!({"stage": "sent", "id": event.message_id, "payload": sent})
            );
        }
    })?;
    let (queue, _) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    })?;
    app.local(INGRESS, queue)?;
    let effect = Arc::new(OnceLock::new());
    let sink = effect.clone();
    let failure = Arc::new(OnceLock::new());
    let failed = failure.clone();
    let fail_first = args.fail_first;
    app.handle::<PutReading, _, _>(INGRESS, move |reading, context| {
        let sink = sink.clone();
        let failed = failed.clone();
        async move {
            if reading.sensor != "clr-original"
                || reading.sequence != 41
                || reading.note.as_deref() != Some("München λ")
            {
                return Err(QueueError::Handler);
            }
            let id = context.envelope().id();
            if fail_first && failed.set(id).is_ok() {
                return Err(QueueError::Handler);
            }
            sink.set((id, reading)).map_err(|_| QueueError::Handler)
        }
    })?;
    let app = app.build();
    let origin = TrustedOrigin::authenticated("kafka-fixture", "configured-ingress", None)?;
    let ingress = app.bind_inline_ingress(INGRESS, origin.clone())?;
    println!("{}", json!({"stage": "ready", "group": group}));
    command("go")?;
    check_one_way(&app, &hub, &origin, &outgoing, &probe, &args.outbound).await?;
    drop(hub);
    let original = Envelope::encode(&outgoing)?.correlated(Uuid::new_v4(), Uuid::new_v4())?;
    app.dispatch(
        MessageContext::new(origin, original.clone(), chrono::Utc::now()),
        true,
    )
    .await?;
    check_outbound(&probe, &args.outbound, &codec, &original)?;
    let mut held = receive(&mut receiver, args.timeout_seconds).await?;
    // No position-derived fallback: the sending application must supply its ID.
    let delivery = codec.decode_received(&held, None)?;
    if delivery.coordinates.topic != args.inbound {
        return Err("unexpected original topic".into());
    }
    let WolverineDecoded::Message(original) = delivery.decoded else {
        return Err("expected an ordinary message".into());
    };
    let id = original.envelope.id();
    let coords = &delivery.coordinates;
    observe(&probe, &group, coords, id, "beforeHandler", Offset::Invalid)?;
    let mut envelope = original.envelope;
    if fail_first {
        let result = ingress.dispatch(envelope, &Cancellation::new()).await;
        if !matches!(result, Err(BusError::Queue(QueueError::Handler)))
            || failure.get() != Some(&id)
            || effect.get().is_some()
            || receiver.pending() != 1
        {
            return Err("expected one failed handler and an unfinished original".into());
        }
        observe(&probe, &group, coords, id, "handlerFailed", Offset::Invalid)?;
        // Never complete, seek, republish or dispatch the held record again.
        drop(held);
        receiver.shutdown().await?;
        observe(&probe, &group, coords, id, "afterClose", Offset::Invalid)?;
        receiver = connect().await?;
        held = receive(&mut receiver, args.timeout_seconds).await?;
        let again = codec.decode_received(&held, None)?;
        let WolverineDecoded::Message(redelivered) = again.decoded else {
            return Err("redelivery was not an ordinary message".into());
        };
        envelope = redelivered.envelope;
        if again.coordinates != *coords || again.key != delivery.key || envelope.id() != id {
            return Err("redelivery changed the original coordinates, key or ID".into());
        }
        observe(
            &probe,
            &group,
            &again.coordinates,
            envelope.id(),
            "redelivered",
            Offset::Invalid,
        )?;
    }
    ingress.dispatch(envelope, &Cancellation::new()).await?;
    let (handled_id, reading) = effect.get().ok_or("missing typed handler effect")?;
    if *handled_id != id {
        return Err("handler did not process this original".into());
    }
    println!(
        "{}",
        json!({"stage": "handler", "id": handled_id, "payload": reading})
    );
    observe(&probe, &group, coords, id, "beforeSettle", Offset::Invalid)?;
    if receiver.complete(&held).await? != Settlement::Committed || receiver.pending() != 0 {
        return Err("original was not committed and drained".into());
    }
    observe(
        &probe,
        &group,
        coords,
        id,
        "settled",
        Offset::Offset(coords.offset + 1),
    )?;
    command("stop")?;
    drop(ingress);
    drop(app);
    receiver.shutdown().await?;
    if fail_first {
        observe(
            &probe,
            &group,
            coords,
            id,
            "afterSuccessClose",
            Offset::Offset(coords.offset + 1),
        )?;
    }
    Arc::try_unwrap(publisher)
        .map_err(|_| "publisher still in use after application drain")?
        .shutdown()
        .await?;
    drop(probe);
    println!("{}", json!({"stage": "drained", "handled": 1}));
    Ok(())
}
