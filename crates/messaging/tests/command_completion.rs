//! Native command completion over independent loopback request and response sockets.
#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, WireMessage};
use raddle::{ExecutionError, Request, RuntimeBuilder};
use raddle_messaging::{
    BusBuilder, BusError, Cancellation, CommandCompleted, InvokeError, InvokeOptions, LocalQueue,
    MessageContext, MissingResponse, QueueMode, QueueSettings, RemoteResponder, ReplyHubInvoker,
    ReturnedMessages, TrustedOrigin,
};
use raddle_tcp::{Consumer, Delivery, Endpoint, Limits, Peer, Publisher, Receiver};
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
struct Record(u32);
impl WireMessage for Record {
    const NAME: &'static str = "test.record";
    const VERSION: u32 = 1;
}
impl Request for Record {
    type Reply = CommandCompleted;
    type Error = std::io::Error;
}

fn origin(source: &str) -> TrustedOrigin {
    TrustedOrigin::authenticated("tenant", source, None).unwrap()
}

fn publisher(alias: &str, addr: SocketAddr) -> Publisher {
    let endpoint = Endpoint::try_new(addr.ip().to_string(), addr.port()).unwrap();
    Publisher::try_new(
        BTreeMap::from([(alias.into(), endpoint)]),
        Limits::default(),
    )
    .unwrap()
}

// Observe actual publisher success, not just entry into the receiving callback.
struct Confirmed(Publisher, mpsc::UnboundedSender<Uuid>);
impl Transport for Confirmed {
    async fn publish(&self, destination: &str, envelope: &Envelope) -> Result<(), TransportError> {
        self.0.publish(destination, envelope).await?;
        self.1.send(envelope.id()).unwrap();
        Ok(())
    }
}

struct Inbox(mpsc::UnboundedSender<Envelope>);
impl Transport for Inbox {
    async fn publish(&self, _: &str, envelope: &Envelope) -> Result<(), TransportError> {
        self.0.send(envelope.clone()).unwrap();
        Ok(())
    }
}

#[tokio::test]
async fn inferred_unit_returns_nothing_and_required_reply_is_missing() {
    assert!(().into_envelopes().unwrap().is_empty());
    let (tx, mut frames) = mpsc::unbounded_channel();
    let mut sender = BusBuilder::new(RuntimeBuilder::default().build());
    sender.remote("requests", Inbox(tx.clone())).unwrap();
    sender.route::<Record>("requests").unwrap();
    let (queue, _) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    })
    .unwrap();
    let mut peer = BusBuilder::new(RuntimeBuilder::default().build());
    peer.local("handler", queue).unwrap();
    peer.remote("replies", Inbox(tx)).unwrap();
    peer.response_route(&origin("client"), "replies").unwrap();
    peer.route::<Record>("handler").unwrap();
    peer.route::<CommandCompleted>("replies").unwrap();
    peer.handle_returning("handler", |_: Record, _| async { Ok(()) })
        .unwrap();
    let peer = peer.build();
    peer.send(&Record(1), origin("client")).await.unwrap();
    assert!(frames.try_recv().is_err());
    let id = sender
        .build()
        .send_requiring_response::<_, CommandCompleted>(&Record(2), "replies")
        .await
        .unwrap();
    let request = frames.try_recv().unwrap();
    assert_eq!(request.id(), id);
    peer.dispatch(
        MessageContext::new(origin("client"), request, Utc::now()),
        true,
    )
    .await
    .unwrap();
    let missing = frames.try_recv().unwrap();
    assert_eq!(missing.causation_id(), Some(id));
    assert_eq!(
        missing.decode::<MissingResponse>().unwrap(),
        MissingResponse {
            contract: CommandCompleted::NAME.into(),
            version: CommandCompleted::VERSION,
        }
    );
    assert!(frames.try_recv().is_err());
}

#[derive(Serialize, Deserialize)]
struct NativeReply {
    body: Option<Vec<u8>>,
}
impl WireMessage for NativeReply {
    const NAME: &'static str = "raddle.native-reply";
    const VERSION: u32 = 1;
}

impl Consumer for Inbox {
    async fn accept(&self, _: Peer, envelope: Envelope) -> Delivery {
        self.0.send(envelope).unwrap();
        Delivery::Accepted
    }
}

#[tokio::test]
async fn command_completion_is_local_first_and_waits_beyond_tcp_acceptance() {
    tokio::time::timeout(Duration::from_secs(30), exercise())
        .await
        .unwrap();
}

async fn exercise() {
    let requests = Receiver::bind((Ipv4Addr::LOCALHOST, 0).into(), Limits::default())
        .await
        .unwrap();
    let replies = Receiver::bind((Ipv4Addr::LOCALHOST, 0).into(), Limits::default())
        .await
        .unwrap();
    let request_addr = requests.local_addr().unwrap();
    let reply_addr = replies.local_addr().unwrap();
    let (incoming, mut inbox) = mpsc::unbounded_channel();
    let (outgoing, mut responses) = mpsc::unbounded_channel();
    let stop = CancellationToken::new();
    let receiving = tokio::spawn(requests.run(Arc::new(Inbox(incoming)), stop.clone()));
    let returning = tokio::spawn(replies.run(Arc::new(Inbox(outgoing)), stop.clone()));
    let (confirmed, mut receipts) = mpsc::unbounded_channel();
    let invoker = Arc::new(
        ReplyHubInvoker::new(
            Confirmed(publisher("commands", request_addr), confirmed),
            1,
            "replies",
            [("commands".into(), "server".into())],
        )
        .unwrap(),
    );
    let caller = |runtime: RuntimeBuilder| {
        let mut builder = BusBuilder::new(runtime.build());
        builder
            .remote("commands", publisher("commands", request_addr))
            .unwrap();
        builder.route::<Record>("commands").unwrap();
        builder.remote_invoker(invoker.clone(), true);
        builder.build()
    };
    let (effects, mut recorded) = mpsc::unbounded_channel();
    let local_effects = effects.clone();
    let mut local = RuntimeBuilder::default();
    local
        .handle(move |Record(id)| {
            let effects = local_effects.clone();
            async move {
                if id == 8 {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::PermissionDenied,
                        "local command refused",
                    ));
                }
                effects.send(("local", id)).unwrap();
                Ok(CommandCompleted)
            }
        })
        .unwrap();
    let local_bus = caller(local);
    local_bus
        .send_and_wait(Record(0), origin("client"))
        .await
        .unwrap();
    assert_eq!(recorded.try_recv().unwrap(), ("local", 0));
    let result = local_bus.send_and_wait(Record(8), origin("client")).await;
    assert!(matches!(
        result,
        Err(InvokeError::Local(ExecutionError::Handler(error)))
            if error.kind() == std::io::ErrorKind::PermissionDenied
                && error.to_string() == "local command refused"
    ));
    assert!(recorded.try_recv().is_err());
    assert_eq!(invoker.pending().unwrap(), 0);
    assert!(receipts.try_recv().is_err());
    assert!(inbox.try_recv().is_err());

    let (entered, mut handlers) = mpsc::unbounded_channel();
    let mut server = RuntimeBuilder::default();
    server
        .handle(move |Record(id)| {
            let effects = effects.clone();
            let (release, gate) = oneshot::channel::<()>();
            entered.send((id, release)).unwrap();
            async move {
                gate.await.unwrap();
                if id == 2 {
                    return Err(std::io::Error::other("terminal rejection"));
                }
                effects.send(("remote", id)).unwrap();
                Ok(CommandCompleted)
            }
        })
        .unwrap();
    let mut responder = RemoteResponder::new(
        publisher("replies", reply_addr),
        server.build(),
        ["replies".into()],
    )
    .unwrap();
    responder.handle::<Record>().unwrap();
    let responder = Arc::new(responder);
    let bus = caller(RuntimeBuilder::default());
    let mut late = None;
    for id in 1..=7 {
        let client = bus.clone();
        let cancel = Cancellation::new();
        let signal = cancel.clone();
        let call = tokio::spawn(async move {
            let command = Record(id);
            let origin = origin("client");
            match id {
                3 => client
                    .invoke_with(
                        command,
                        origin,
                        InvokeOptions {
                            remote_timeout: Duration::from_secs(1),
                            ..Default::default()
                        },
                    )
                    .await
                    .map(|_| ()),
                5 => {
                    let context = MessageContext::new(
                        origin,
                        Envelope::encode(&command).unwrap(),
                        Utc::now(),
                    )
                    .with_cancellation(signal);
                    client
                        .invoke_context(command, context, InvokeOptions::default())
                        .await
                        .map(|_| ())
                }
                _ => client.send_and_wait(command, origin).await,
            }
        });
        let original = inbox.recv().await.unwrap();
        let request_id = original.id();
        let token = original.headers()["raddle-request-token"]
            .parse::<Uuid>()
            .unwrap();
        let server = responder.clone();
        let handling = tokio::spawn(async move {
            let context = MessageContext::new(origin("client"), original, Utc::now());
            server.respond(&context).await.unwrap();
        });
        let (observed, release) = handlers.recv().await.unwrap();
        assert_eq!(observed, id);
        assert_eq!(receipts.recv().await.unwrap(), request_id);
        assert_eq!(invoker.pending().unwrap(), 1);
        assert!(!call.is_finished());
        assert!(recorded.try_recv().is_err());
        assert!(responses.try_recv().is_err());
        if let Some(previous) = late.take() {
            assert!(!invoker.accept_reply(&origin("server"), previous).unwrap());
            assert_eq!(invoker.pending().unwrap(), 1);
            assert!(!call.is_finished());
        }
        let mut call = Some(call);
        if id == 6 {
            let dropped = call.take().unwrap();
            dropped.abort();
            assert!(dropped.await.unwrap_err().is_cancelled());
            assert_eq!(invoker.pending().unwrap(), 0);
        } else if id == 3 || id == 5 {
            if id == 5 {
                cancel.cancel();
            }
            let result = call.take().unwrap().await.unwrap();
            assert!(matches!(
                (id, result),
                (3, Err(InvokeError::TimedOut)) | (5, Err(InvokeError::Cancelled))
            ));
            assert_eq!(invoker.pending().unwrap(), 0);
        }
        assert!(responses.try_recv().is_err());
        release.send(()).unwrap();
        handling.await.unwrap();
        let ack = responses.recv().await.unwrap();
        assert_eq!(ack.correlation_id(), Some(token));
        assert_eq!(ack.causation_id(), Some(request_id));
        let frame = ack.decode::<NativeReply>().unwrap();
        if id == 2 {
            assert!(frame.body.is_none());
            assert!(recorded.try_recv().is_err());
        } else {
            let completion =
                Envelope::from_slice(&frame.body.unwrap(), Default::default()).unwrap();
            assert_eq!(completion.contract(), "raddle.command-completed");
            assert_eq!(completion.version(), 1);
            assert!(completion.plaintext_payload().unwrap().is_null());
            assert_eq!(
                completion.decode::<CommandCompleted>().unwrap(),
                CommandCompleted
            );
            assert_eq!(recorded.try_recv().unwrap(), ("remote", id));
        }
        if let Some(call) = call {
            let mut wire = serde_json::to_value(&ack).unwrap();
            let outer = wire.as_object_mut().unwrap();
            assert!(outer.remove("causation_id").is_some());
            let bytes = serde_json::to_vec(&wire).unwrap();
            let missing = Envelope::from_slice(&bytes, Default::default()).unwrap();
            assert_eq!(missing.correlation_id(), Some(token));
            assert_eq!(missing.causation_id(), None);
            let wrong_cause = ack.clone().correlated(token, ack.id()).unwrap();
            assert_ne!(wrong_cause.causation_id(), Some(request_id));
            for invalid in [missing, wrong_cause] {
                assert!(!invoker.accept_reply(&origin("server"), invalid).unwrap());
                assert_eq!(invoker.pending().unwrap(), 1);
                assert!(!call.is_finished());
            }
            assert!(invoker.accept_reply(&origin("server"), ack).unwrap());
            let result = call.await.unwrap();
            if id == 2 {
                assert!(matches!(
                    result,
                    Err(InvokeError::Bus(BusError::RemoteFailure))
                ));
            } else {
                result.unwrap();
            }
        } else {
            late = Some(ack);
        }
        assert_eq!(invoker.pending().unwrap(), 0);
        assert!(responses.try_recv().is_err());
    }
    stop.cancel();
    receiving.await.unwrap().unwrap();
    returning.await.unwrap().unwrap();
    assert!(responses.recv().await.is_none());
    assert!(inbox.recv().await.is_none());
}
