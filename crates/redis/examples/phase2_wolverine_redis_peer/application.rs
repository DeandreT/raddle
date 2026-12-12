use std::io::{self, Write};
use std::net::{Ipv4Addr, SocketAddrV4};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use raddle::transport::{Transport, TransportError};
use raddle::wire::Envelope;
use raddle::{Request, RuntimeBuilder};
use raddle_messaging::{
    BusBuilder, BusError, Cancellation, InvokeError, LocalQueue, MessageContext, QueueError,
    QueueMode, QueueSettings, ReplyHubInvoker, TrustedOrigin,
};
use raddle_redis::wolverine::{WolverinePublisher, WolverineRedisPeer};
use raddle_redis::{Broker, GroupStart, HeldMessage, MultiplexedConnection, Ownership, Source};
use raddle_serialization::wolverine::WolverineDecoded;
use redis::streams::{StreamPendingCountReply, StreamPendingId, StreamRangeReply};
use serde_json::json;
use uuid::Uuid;

use super::{Args, PutReading, ReadingReceipt};

pub(super) const RPC_HEADERS: [&str; 3] = [
    "raddle-reply-to",
    "raddle-request-token",
    "raddle-reply-mode",
];

impl Request for PutReading {
    type Reply = ReadingReceipt;
    type Error = std::convert::Infallible;
}

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

pub(super) fn validate(args: &Args) -> Result<()> {
    let address: SocketAddrV4 = args.broker_uri.parse()?;
    if *address.ip() != Ipv4Addr::LOCALHOST
        || address.port() == 0
        || args.redis_db != 0
        || args.inbound == args.outbound
        || !(1..=120).contains(&args.timeout_seconds)
    {
        return Err("use 127.0.0.1:PORT, DB 0, distinct streams and a bounded timeout".into());
    }
    Ok(())
}

fn command(expected: &str) -> Result<()> {
    io::stdout().flush()?;
    let mut line = String::new();
    io::stdin().read_line(&mut line)?;
    if line.trim_end() != expected {
        return Err("unexpected Redis application control".into());
    }
    Ok(())
}

#[derive(Clone, Copy, serde::Serialize)]
#[serde(rename_all = "camelCase")]
enum Boundary {
    BeforeHandler,
    BeforeSettle,
    Settled,
}

impl Boundary {
    fn verify(
        self,
        rows: &[StreamPendingId],
        entry: &str,
        owner: &str,
        generation: usize,
    ) -> Result<()> {
        match (self, rows) {
            (Self::Settled, []) => Ok(()),
            (Self::BeforeHandler | Self::BeforeSettle, [row])
                if row.id == entry
                    && row.consumer == owner
                    && row.times_delivered == generation =>
            {
                Ok(())
            }
            _ => Err("unexpected original Redis entry custody".into()),
        }
    }
}

// This independent connection only reads broker state. Stream retention says
// nothing about whether this consumer group acknowledged the original.
async fn pending(
    observer: &mut MultiplexedConnection,
    held: &HeldMessage,
    owner: &str,
    id: Uuid,
    stage: Boundary,
) -> Result<()> {
    let reply: StreamPendingCountReply = redis::cmd("XPENDING")
        .arg(held.stream())
        .arg(held.group())
        .arg(held.id())
        .arg(held.id())
        .arg(1)
        .query_async(observer)
        .await?;
    let row = reply.ids.first();
    println!(
        "{}",
        json!({
            "stage": stage, "id": id, "stream": held.stream(), "group": held.group(),
            "entryId": held.id(), "consumer": owner, "owner": row.map(|r| &r.consumer),
            "generation": row.map(|r| r.times_delivered), "pending": reply.ids.len()
        })
    );
    stage.verify(&reply.ids, held.id(), owner, held.attempt())
}

pub(super) async fn run(
    args: &Args,
    broker: Broker,
    peer: WolverineRedisPeer,
    source: Source,
) -> Result<()> {
    let timeout = Duration::from_secs(args.timeout_seconds);
    let mut receiver = broker
        .receiver(
            "inbound",
            &args.group,
            source,
            Ownership::Owned,
            GroupStart::Beginning,
        )
        .await?;
    let observer = redis::Client::open(format!("redis://{}/0", args.broker_uri))?;
    let mut observer =
        tokio::time::timeout(timeout, observer.get_multiplexed_async_connection()).await??;
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    let publisher = WolverinePublisher::new(broker.clone(), peer.codec().clone());
    let hub = Arc::new(ReplyHubInvoker::new(
        WolverinePublisher::new(broker.clone(), peer.codec().clone()),
        1,
        "replies",
        [("outbound".into(), "released".into())],
    )?);
    builder.remote(
        "outbound",
        WolverinePublisher::new(broker, peer.codec().clone()),
    )?;
    builder.route::<PutReading>("outbound")?;
    builder.remote_invoker(hub.clone(), true);
    let published = Arc::new(OnceLock::new());
    let observed = published.clone();
    builder.wire_tap("outbound", move |event| {
        if event.succeeded {
            let _ = observed.set(event.message_id);
        }
    })?;
    let (queue, _) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    })?;
    builder.local("readings", queue)?;
    let effect = Arc::new(OnceLock::new());
    let recorded = effect.clone();
    builder.handle("readings", move |reading: PutReading, context| {
        let recorded = recorded.clone();
        async move {
            let id = context.envelope().id();
            recorded
                .set((id, reading.clone()))
                .map_err(|_| QueueError::Handler)?;
            println!("{}", json!({"stage":"handler","id":id,"payload":reading}));
            Ok(())
        }
    })?;
    let bus = builder.build();
    let origin = TrustedOrigin::authenticated(&args.tenant, "redis-peer", None)?;
    let ingress = bus.bind_inline_ingress("readings", origin.clone())?;
    let outgoing = PutReading {
        sensor: "rust-original".into(),
        sequence: 42,
        note: Some("東京 雪".into()),
    };
    let correlation = Uuid::new_v4();
    let parent = Uuid::new_v4();
    let envelope = Envelope::encode(&outgoing)?.correlated(correlation, parent)?;
    for key in RPC_HEADERS {
        let rpc = envelope.clone().with_header(key.into(), "rpc".into())?;
        assert_eq!(
            publisher
                .publish_scoped("outbound", Some(&args.tenant), &rpc)
                .await,
            Err(TransportError::Rejected)
        );
    }
    assert!(matches!(
        bus.invoke(outgoing.clone(), origin.clone()).await,
        Err(InvokeError::Bus(BusError::Transport(
            TransportError::Rejected
        )))
    ));
    let pending_calls = hub.pending()?;
    let entries: u64 = redis::cmd("XLEN")
        .arg(&args.outbound)
        .query_async(&mut observer)
        .await?;
    assert_eq!((pending_calls, entries), (0, 0));
    println!(
        "{}",
        json!({"stage":"ready","consumer":receiver.consumer_id(),"rpc":"rejected","pending":pending_calls,"entries":entries})
    );
    command("go")?;
    tokio::time::timeout(timeout, async {
        let original=envelope.id();
        bus.dispatch(MessageContext::new(origin,envelope,chrono::Utc::now()),true).await?;
        let sent = *published.get().ok_or("missing MessageBus publication")?;
        assert_eq!(sent,original);
        let stored:StreamRangeReply=redis::cmd("XRANGE").arg(&args.outbound).arg("-").arg("+").arg("COUNT").arg(2).query_async(&mut observer).await?;
        let [entry]=stored.ids.as_slice() else {return Err("expected one outbound Redis entry".into())};
        for (key,id) in [("wolverine-id",sent),("wolverine-correlation-id",correlation),("wolverine-parent-id",parent)] {
            assert_eq!(entry.get::<String>(key),Some(id.to_string()));
        }
        println!("{}", json!({"stage":"sent","id":sent,"payload":outgoing,"correlation":correlation,"parent":parent,"entryId":entry.id}));
        let (mut held, message) = loop {
            let mut batch = peer
                .receive_batch(
                    &mut receiver,
                    1,
                    Duration::from_millis(500),
                    Duration::from_secs(180),
                )
                .await?;
            match batch.pop() {
                None => continue,
                Some(Ok((held, WolverineDecoded::Message(message)))) => break (held, message),
                Some(_) => return Err("expected one Wolverine original".into()),
            }
        };
        let id = message.envelope.id();
        if message.metadata.id != Some(id)
            || sent == id
            || message.metadata.is_response
            || held.stream() != args.inbound
            || held.group() != args.group
            || held.attempt() != 1
        {
            return Err("expected a fresh independent Redis original".into());
        }
        let owner = receiver.consumer_id();
        pending(&mut observer, &held, owner, id, Boundary::BeforeHandler).await?;
        ingress
            .dispatch(message.envelope, &Cancellation::new())
            .await?;
        let expected = PutReading {
            sensor: "clr-original".into(),
            sequence: 41,
            note: Some("München λ".into()),
        };
        if effect.get() != Some(&(id, expected)) {
            return Err("registered effect did not match the Redis original".into());
        }
        pending(&mut observer, &held, owner, id, Boundary::BeforeSettle).await?;
        held.complete().await?;
        pending(&mut observer, &held, owner, id, Boundary::Settled).await?;
        Ok::<_, Box<dyn std::error::Error>>(())
    })
    .await??;
    command("stop")?;
    drop(ingress);
    drop(bus);
    drop(receiver);
    drop(observer);
    println!("{}", json!({"stage":"drained"}));
    Ok(())
}

#[test]
fn reclaimed_or_early_acked_entry_cannot_prove_handler_custody() {
    let rows = [StreamPendingId {
        id: "41-0".into(),
        consumer: "caller".into(),
        last_delivered_ms: 19,
        times_delivered: 1,
    }];
    for stage in [Boundary::BeforeHandler, Boundary::BeforeSettle] {
        assert!(stage.verify(&rows, "41-0", "caller", 1).is_ok());
        assert!(stage.verify(&rows, "42-0", "caller", 1).is_err());
        assert!(stage.verify(&rows, "41-0", "previous", 1).is_err());
        assert!(stage.verify(&rows, "41-0", "caller", 2).is_err());
        assert!(stage.verify(&[], "41-0", "caller", 1).is_err());
    }
    assert!(
        Boundary::Settled
            .verify(&rows, "41-0", "caller", 1)
            .is_err()
    );
    assert!(Boundary::Settled.verify(&[], "41-0", "caller", 1).is_ok());
}
