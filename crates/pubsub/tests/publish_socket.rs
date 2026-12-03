//! Native loopback Google Publisher protocol fixture; no subscription or database.
#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::DateTime;
use raddle::wire::{Envelope, WireMessage};
use raddle_pubsub::{Code, Endpoint, PublishError, PublishReceipt, Publisher};
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::time::timeout;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use tonic::{Request, Response, Status};
use uuid::Uuid;

#[allow(dead_code, missing_docs, clippy::all)]
mod protocol {
    tonic::include_proto!("google.pubsub.v1");
}

use protocol::publisher_server::{Publisher as Broker, PublisherServer};
use protocol::{PublishRequest, PublishResponse, PubsubMessage};

const A: &str = "projects/orders-alpha/topics/orders";
const B: &str = "projects/orders-beta/topics/orders";

struct Accepted {
    request: PublishRequest,
    assigned_ids: Vec<String>,
}

#[derive(Clone, Default)]
struct Fixture {
    accepted: Arc<Mutex<Vec<Accepted>>>,
}

#[tonic::async_trait]
impl Broker for Fixture {
    async fn publish(
        &self,
        request: Request<PublishRequest>,
    ) -> Result<Response<PublishResponse>, Status> {
        let (tenant, token, routing) = match request.get_ref().topic.as_str() {
            A => (
                "tenant-a",
                "Bearer local-a",
                "topic=projects%2Forders-alpha%2Ftopics%2Forders",
            ),
            B => (
                "tenant-b",
                "Bearer local-b",
                "topic=projects%2Forders-beta%2Ftopics%2Forders",
            ),
            _ => return Err(Status::not_found("fixture topic")),
        };
        if request
            .metadata()
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            != Some(token)
            || request
                .metadata()
                .get("x-goog-request-params")
                .and_then(|value| value.to_str().ok())
                != Some(routing)
        {
            return Err(Status::permission_denied(
                "fixture credential or topic binding",
            ));
        }
        assert!(request.metadata().get("grpc-timeout").is_some());
        let request = request.into_inner();
        let key = request.messages[0].ordering_key.as_str();
        for message in &request.messages {
            assert_eq!(message.attributes["tenant-id"], tenant);
            assert_eq!(message.ordering_key, key);
            assert!(message.message_id.is_empty());
            assert!(message.publish_time.is_none());
        }
        let mut accepted = self.accepted.lock().unwrap();
        let send = accepted.len();
        let ids: Vec<_> = (0..request.messages.len())
            .map(|index| format!("{}", 10_000 - 100 * send - index))
            .collect();
        // A is accepted before the first response is lost. A short reply on
        // the last call also cannot prove a partial result for any member.
        let lose_first = request.topic == A && send == 0;
        let short_reply = key == "short-reply";
        accepted.push(Accepted {
            request,
            assigned_ids: ids.clone(),
        });
        if lose_first {
            return Err(Status::unavailable(
                "fixture lost the response after acceptance",
            ));
        }
        let message_ids = if short_reply {
            ids.into_iter().take(1).collect()
        } else {
            ids
        };
        Ok(Response::new(PublishResponse { message_ids }))
    }
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct OrderPlaced(String);

impl WireMessage for OrderPlaced {
    const NAME: &'static str = "pubsub.order-placed";
    const VERSION: u32 = 3;
}

fn envelope(id: u128, order: &str) -> Envelope {
    Envelope::with_identity(
        Uuid::from_u128(id),
        DateTime::from_timestamp(1_800_000_000, 123).unwrap(),
        &OrderPlaced(order.into()),
    )
    .unwrap()
    .correlated(Uuid::from_u128(101), Uuid::from_u128(102))
    .unwrap()
    .with_header("tenant-id".into(), "forged-tenant".into())
    .unwrap()
    .with_header("destination".into(), B.into())
    .unwrap()
    .with_header("authorization".into(), "not-a-broker-credential".into())
    .unwrap()
    .with_header(
        "group-id".into(),
        "caller-header-is-not-routing-authority".into(),
    )
    .unwrap()
}

fn assert_wire(message: &PubsubMessage, expected: &Envelope, tenant: &str, ordering_key: &str) {
    assert_eq!(message.data, expected.to_vec().unwrap());
    let decoded = Envelope::from_slice(&message.data, Default::default()).unwrap();
    assert_eq!(
        decoded.decode::<OrderPlaced>().unwrap(),
        expected.decode::<OrderPlaced>().unwrap()
    );
    assert_eq!(decoded.id(), expected.id());
    assert_eq!(decoded.version(), 3);
    assert_eq!(decoded.created_at(), expected.created_at());
    assert_eq!(decoded.correlation_id(), Some(Uuid::from_u128(101)));
    assert_eq!(decoded.causation_id(), Some(Uuid::from_u128(102)));
    assert_eq!(decoded.headers(), expected.headers());
    assert_eq!(
        message.attributes,
        BTreeMap::from([
            (
                "content-type".into(),
                "application/vnd.raddle.envelope+json".into()
            ),
            ("id".into(), expected.id().to_string()),
            ("message-type".into(), "pubsub.order-placed".into()),
            ("tenant-id".into(), tenant.into()),
        ])
    );
    assert_eq!(message.ordering_key, ordering_key);
}

#[tokio::test]
async fn publish_preserves_scoped_wire_identity_and_confirms_only_complete_receipts() {
    let fixture = Fixture::default();
    let broker = fixture.clone();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel();
    let server = tokio::spawn(async move {
        Server::builder()
            .add_service(PublisherServer::new(broker))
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
    let a = Publisher::new(
        channel.clone(),
        A,
        "tenant-a",
        "Bearer local-a".parse().unwrap(),
    )
    .unwrap();
    let b = Publisher::new(
        channel.clone(),
        B,
        "tenant-b",
        "Bearer local-b".parse().unwrap(),
    )
    .unwrap();
    let wrong_credential = Publisher::new(
        channel.clone(),
        A,
        "tenant-a",
        "Bearer local-b".parse().unwrap(),
    )
    .unwrap();
    assert!(matches!(
        Publisher::new(
            channel,
            "projects/orders-alpha/subscriptions/orders",
            "tenant-a",
            "Bearer local-a".parse().unwrap()
        ),
        Err(PublishError::Invalid)
    ));
    let originals = [envelope(1, "first"), envelope(2, "second")];
    assert_eq!(
        a.publish("tenant-b", &originals[0], None).await,
        Err(PublishError::WrongTenant)
    );
    assert_eq!(
        wrong_credential
            .publish("tenant-a", &originals[0], None)
            .await,
        Err(PublishError::Rejected(Code::PermissionDenied))
    );
    assert!(fixture.accepted.lock().unwrap().is_empty());

    let key = Some("orders/42");
    assert_eq!(
        a.publish_batch("tenant-a", &originals, key).await,
        Err(PublishError::Unconfirmed(Code::Unavailable))
    );
    assert_eq!(
        fixture.accepted.lock().unwrap().len(),
        1,
        "no implicit retry"
    );

    let neighbor = envelope(3, "neighbor");
    assert_eq!(
        b.publish("tenant-b", &neighbor, None).await.unwrap(),
        PublishReceipt {
            envelope_id: neighbor.id(),
            message_id: "9900".into(),
        }
    );
    let retry = a.publish_batch("tenant-a", &originals, key).await.unwrap();
    assert_eq!(
        retry,
        [
            PublishReceipt {
                envelope_id: originals[0].id(),
                message_id: "9800".into()
            },
            PublishReceipt {
                envelope_id: originals[1].id(),
                message_id: "9799".into()
            },
        ]
    );
    assert_eq!(
        a.publish_batch("tenant-a", &originals, Some("short-reply"))
            .await,
        Err(PublishError::InvalidReceipt)
    );

    {
        let accepted = fixture.accepted.lock().unwrap();
        let [first, independent, retry, incomplete] = accepted.as_slice() else {
            panic!("expected exactly four publications accepted by the fixture");
        };
        assert_eq!(first.request.topic, A);
        assert_eq!(
            first.request, retry.request,
            "retry retains the exact topic and native messages"
        );
        assert_ne!(
            first.assigned_ids, retry.assigned_ids,
            "a retry can create duplicate publications"
        );
        assert_eq!(independent.request.topic, B);
        assert_eq!(independent.request.messages.len(), 1);
        assert_wire(&independent.request.messages[0], &neighbor, "tenant-b", "");
        assert_eq!(first.request.messages.len(), 2);
        for (message, original) in first.request.messages.iter().zip(&originals) {
            assert_wire(message, original, "tenant-a", "orders/42");
        }
        assert_eq!(incomplete.request.messages.len(), 2);
    }
    drop((a, b, wrong_credential));
    stop.send(()).unwrap();
    timeout(Duration::from_secs(8), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}
