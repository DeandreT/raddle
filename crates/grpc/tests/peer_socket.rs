//! Native peer transports and application-bus fallback on actual HTTP/2 sockets.
#![allow(clippy::unwrap_used)]

use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, WireMessage};
use raddle::{Request, RuntimeBuilder};
use raddle_grpc::peer::protocol::peer_client::PeerClient as GeneratedClient;
use raddle_grpc::peer::protocol::{EnvelopeBatch, EnvelopeFrame, Receipt};
use raddle_grpc::peer::{Delivery, PeerBuilder, PeerClient, PeerEndpoint};
use raddle_grpc::{Authenticated, AuthenticationError, GrpcBuilder, GrpcCall, Principal};
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Channel, Endpoint, Server};

const BUDGET: Duration = Duration::from_secs(5);

#[derive(Serialize, Deserialize)]
struct Work(u32);
impl WireMessage for Work {
    const NAME: &'static str = "peer.example.work";
    const VERSION: u32 = 1;
}
impl Request for Work {
    type Reply = ResultValue;
    type Error = Infallible;
}

#[derive(Serialize, Deserialize)]
struct ResultValue(String, u32);
impl WireMessage for ResultValue {
    const NAME: &'static str = "peer.example.result";
    const VERSION: u32 = 1;
}

struct Running {
    channel: Channel,
    stop: Option<oneshot::Sender<()>>,
    task: JoinHandle<Result<(), tonic::transport::Error>>,
}

impl Running {
    async fn start(consumer: impl raddle_grpc::peer::PeerConsumer) -> Self {
        let mut handlers = RuntimeBuilder::default();
        handlers
            .handle(|request: Authenticated<Work>| async move {
                Ok(ResultValue(
                    request.principal().tenant().into(),
                    request.message().0 * 2,
                ))
            })
            .unwrap();
        let grpc = GrpcBuilder::new(handlers.build(), |bearer: String| async move {
            if bearer == "peer-a" {
                Ok(Principal::new(
                    "tenant-a",
                    "publisher-a",
                    &["peer.health", "peer.send", "peer.call"],
                )
                .unwrap())
            } else {
                Err(AuthenticationError::Rejected)
            }
        })
        .build();
        let mut peer = PeerBuilder::new(grpc.typed(), consumer);
        peer.request::<Work>().unwrap();
        let peer = peer.build("peer.health", "peer.send", "peer.call").unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(async move {
            Server::builder()
                .add_service(peer)
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                    let _ = stopped.await;
                })
                .await
        });
        let channel = Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        Self {
            channel,
            stop: Some(stop),
            task,
        }
    }

    fn peer(&self, bearer: &str) -> PeerClient {
        PeerClient::new(
            [(
                "remote-a".into(),
                PeerEndpoint::new(self.channel.clone(), bearer, "tenant-a").unwrap(),
            )],
            BUDGET,
        )
        .unwrap()
    }

    async fn close(mut self) {
        self.stop.take().unwrap().send(()).unwrap();
        tokio::time::timeout(BUDGET, &mut self.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn batch_outcome(raw: Vec<Receipt>) -> Vec<i32> {
    raw.into_iter().map(|receipt| receipt.disposition).collect()
}

#[tokio::test]
async fn peer_health_batch_confirmations_retry_identity_and_inline_response() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let server = Running::start({
        let events = Arc::clone(&events);
        move |message: Authenticated<Envelope>| {
            let events = Arc::clone(&events);
            async move {
                let (principal, _, envelope) = message.into_parts();
                assert_eq!(principal.tenant(), "tenant-a");
                assert_eq!(principal.subject(), "publisher-a");
                let decoded = envelope.decode::<Work>().unwrap();
                let mut events = events.lock().unwrap();
                let retried = events.iter().any(|(id, _)| *id == envelope.id());
                events.push((envelope.id(), decoded.0));
                if decoded.0 == 2 && !retried {
                    Delivery::Retry
                } else {
                    Delivery::Accepted
                }
            }
        }
    })
    .await;
    let peer = server.peer("peer-a");
    peer.ping("remote-a").await.unwrap();
    assert!(server.peer("unregistered").ping("remote-a").await.is_err());
    let messages: Vec<_> = (1..=3)
        .map(|value| {
            Envelope::encode(&Work(value))
                .unwrap()
                .with_header("tenant".into(), "spoofed".into())
                .unwrap()
        })
        .collect();
    let receipts = peer.send_batch("remote-a", &messages).await.unwrap();
    assert_eq!(
        receipts,
        [Delivery::Accepted, Delivery::Retry, Delivery::Accepted]
    );
    for (message, result) in messages.iter().zip(receipts) {
        if result == Delivery::Retry {
            peer.publish("remote-a", message).await.unwrap();
        }
    }
    assert_eq!(
        &*events.lock().unwrap(),
        &[
            (messages[0].id(), 1),
            (messages[1].id(), 2),
            (messages[2].id(), 3),
            (messages[1].id(), 2),
        ]
    );

    let mut client = GeneratedClient::new(server.channel.clone());
    let mut call = GrpcCall::new("peer-a", BUDGET).unwrap();
    let first = Envelope::encode(&Work(11)).unwrap();
    let last = Envelope::encode(&Work(12)).unwrap();
    let request = call.request(EnvelopeBatch {
        members: vec![
            EnvelopeFrame {
                envelope: first.to_vec().unwrap(),
            },
            EnvelopeFrame {
                envelope: b"invalid".to_vec(),
            },
            EnvelopeFrame {
                envelope: last.to_vec().unwrap(),
            },
        ],
    });
    let reply = call
        .finish(client.send_batch(request))
        .await
        .unwrap()
        .into_inner();
    use raddle_grpc::peer::protocol::Disposition::{Accepted, Rejected};
    assert_eq!(
        batch_outcome(reply.members),
        [Accepted as i32, Rejected as i32, Accepted as i32]
    );
    assert_eq!(
        &events.lock().unwrap()[4..],
        &[(first.id(), 11), (last.id(), 12)]
    );

    let reply = peer
        .invoke("remote-a", &messages[0], ResultValue::NAME)
        .await
        .unwrap();
    let value = reply.decode::<ResultValue>().unwrap();
    assert_eq!((value.0.as_str(), value.1), ("tenant-a", 2));
    assert_eq!(reply.correlation_id(), Some(messages[0].id()));
    assert!(
        peer.invoke("remote-a", &messages[0], "peer.wrong")
            .await
            .is_err()
    );
    assert_eq!(
        peer.publish("unknown", &messages[0]).await,
        Err(TransportError::Rejected)
    );
    server.close().await;
}

#[cfg(feature = "messaging")]
#[tokio::test]
async fn actual_message_bus_uses_confirmed_grpc_routes_and_retains_tenant_authority() {
    use raddle_grpc::peer::BusPeerConsumer;
    use raddle_messaging::{BusBuilder, LocalQueue, QueueMode, QueueSettings, TrustedOrigin};

    let mut inbound = BusBuilder::new(RuntimeBuilder::default().build());
    let received = Arc::new(Mutex::new(Vec::new()));
    let (queue, _runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 4,
        parallelism: 1,
    })
    .unwrap();
    inbound.local("work", queue).unwrap();
    inbound.route::<Work>("work").unwrap();
    inbound
        .handle("work", {
            let received = Arc::clone(&received);
            move |value: Work, context| {
                let received = Arc::clone(&received);
                async move {
                    received
                        .lock()
                        .unwrap()
                        .push((value.0, context.origin().clone()));
                    Ok(())
                }
            }
        })
        .unwrap();
    let server = Running::start(BusPeerConsumer::new(inbound.build())).await;
    let peer = server.peer("peer-a");
    let mut outbound = BusBuilder::new(RuntimeBuilder::default().build());
    outbound.remote("remote-a", peer.clone()).unwrap();
    outbound.route::<Work>("remote-a").unwrap();
    outbound.remote_invoker(Arc::new(peer), true);
    let outbound = outbound.build();
    let caller = TrustedOrigin::authenticated("tenant-a", "local-app", None).unwrap();
    outbound.send(&Work(4), caller.clone()).await.unwrap();
    assert_eq!(received.lock().unwrap()[0].1.source(), "publisher-a");
    assert_eq!(received.lock().unwrap()[0].1.tenant(), "tenant-a");
    let result = outbound.invoke(Work(5), caller).await.unwrap();
    assert_eq!((result.0.as_str(), result.1), ("tenant-a", 10));
    let other = TrustedOrigin::authenticated("other", "local-app", None).unwrap();
    assert!(outbound.invoke(Work(6), other).await.is_err());
    server.close().await;
}
