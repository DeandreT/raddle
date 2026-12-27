//! Native loopback Google Publisher protocol fixture and durable route integration.
#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use raddle::RuntimeBuilder;
use raddle::grouping::{Dispatch, GroupId};
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, WireMessage};
use raddle_messaging::{BusBuilder, BusError, MessageContext, TrustedOrigin};
use raddle_postgres::{Delivery, DeliveryKind, OutboxWorker, RetryPolicy, Store};
use raddle_pubsub::{
    Channel, Code, Endpoint, PublishError, PublishReceipt, Publisher, PubsubTransport,
};
use serde::{Deserialize, Serialize};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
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
    calls: Arc<AtomicUsize>,
    lose_next_a: Arc<AtomicBool>,
}

#[tonic::async_trait]
impl Broker for Fixture {
    async fn publish(
        &self,
        request: Request<PublishRequest>,
    ) -> Result<Response<PublishResponse>, Status> {
        self.calls.fetch_add(1, Ordering::SeqCst);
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
        // A is accepted before its response is lost.
        let lose_ack = request.topic == A && self.lose_next_a.swap(false, Ordering::SeqCst);
        let short_reply = key == "short-reply";
        accepted.push(Accepted {
            request,
            assigned_ids: ids.clone(),
        });
        if lose_ack {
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

async fn serve(
    fixture: &Fixture,
) -> (
    Channel,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
) {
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
    (channel, stop, server)
}

#[tokio::test]
async fn publish_preserves_scoped_wire_identity_and_confirms_only_complete_receipts() {
    let fixture = Fixture::default();
    let (channel, stop, server) = serve(&fixture).await;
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
    fixture.lose_next_a.store(true, Ordering::SeqCst);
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

#[tokio::test]
#[ignore = "requires a fresh local PostgreSQL cluster via RADDLE_PUBSUB_TEST_PG_SOCKET"]
async fn routes_preflight_and_outbox_rechecks_the_persisted_tenant_before_publish() {
    let socket = std::env::var("RADDLE_PUBSUB_TEST_PG_SOCKET").unwrap();
    let options = PgConnectOptions::new()
        .socket(socket)
        .username(&std::env::var("USER").unwrap())
        .database("postgres");
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect_with(options.clone())
        .await
        .unwrap();
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    let fixture = Fixture::default();
    let (channel, stop, server) = serve(&fixture).await;
    let transport = PubsubTransport::new([
        (
            "orders-a".into(),
            Publisher::new(
                channel.clone(),
                A,
                "tenant-a",
                "Bearer local-a".parse().unwrap(),
            )
            .unwrap(),
        ),
        (
            "orders-b".into(),
            Publisher::new(channel, B, "tenant-b", "Bearer local-b".parse().unwrap()).unwrap(),
        ),
    ])
    .unwrap();
    let routes = |alias: &str| {
        let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
        builder.durable("local-copy", store.clone()).unwrap();
        builder.remote(alias, transport.clone()).unwrap();
        builder.route::<OrderPlaced>("local-copy").unwrap();
        builder.route::<OrderPlaced>(alias).unwrap();
        builder.build()
    };
    let origin =
        |tenant: &str| TrustedOrigin::authenticated(tenant, "verified-fixture", None).unwrap();
    let local_count = || async {
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM raddle_jobs WHERE destination='local-copy'",
        )
        .fetch_one(&pool)
        .await
        .unwrap()
    };
    let probe = envelope(100, "route-probe")
        .with_header("tenant-id".into(), "tenant-a".into())
        .unwrap();
    assert_eq!(
        transport.publish("orders-a", &probe).await,
        Err(TransportError::Rejected)
    );
    assert_eq!(
        transport.publish_scoped("orders-a", None, &probe).await,
        Err(TransportError::Rejected)
    );
    for bus in [routes("orders-a"), routes("unknown")] {
        assert!(matches!(
            bus.dispatch(
                MessageContext::new(origin("tenant-b"), probe.clone(), Utc::now()),
                true
            )
            .await,
            Err(BusError::Transport(TransportError::Rejected))
        ));
    }
    assert_eq!(local_count().await, 0);
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 0);

    let routed = envelope(101, "routed-neighbor");
    routes("orders-b")
        .dispatch(
            MessageContext::new(origin("tenant-b"), routed.clone(), Utc::now()),
            true,
        )
        .await
        .unwrap();
    assert_eq!(local_count().await, 1);
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
    {
        let accepted = fixture.accepted.lock().unwrap();
        assert_eq!(accepted[0].request.topic, B);
        assert_wire(&accepted[0].request.messages[0], &routed, "tenant-b", "");
    }

    let wrong = envelope(102, "stale-tenant-binding")
        .with_header("tenant-id".into(), "tenant-a".into())
        .unwrap();
    let pending = envelope(103, "durable-retry");
    let now = Utc::now();
    let mut scope = store.begin().await.unwrap();
    let wrong_id = scope
        .stage(
            "fixture",
            "tenant-b",
            &wrong,
            &[Delivery::new(DeliveryKind::Remote, "orders-a", now)],
        )
        .await
        .unwrap()[0];
    let pending_id = scope
        .stage(
            "fixture",
            "tenant-a",
            &pending,
            &[Delivery::new(DeliveryKind::Remote, "orders-a", now)],
        )
        .await
        .unwrap()[0];
    scope.commit(now).await.unwrap();
    let snapshot = async |id: Uuid| {
        sqlx::query_as::<_, (String, i32, Uuid, Vec<u8>)>(
            "SELECT status, attempts, message_id, envelope FROM raddle_jobs WHERE id=$1",
        )
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap()
    };
    let original = snapshot(pending_id).await;
    let persisted_bytes = pending.to_vec().unwrap();
    assert_eq!(
        original,
        ("ready".into(), 0, pending.id(), persisted_bytes.clone())
    );
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);

    // Use an independently opened pool so the worker cannot rely on an ingress
    // context. The stale alias binding must refuse the B row without a broker call.
    let worker_pool = PgPoolOptions::new()
        .max_connections(4)
        .connect_with(options)
        .await
        .unwrap();
    let retry_delay = Duration::from_millis(20);
    let policy = RetryPolicy::try_new(retry_delay, retry_delay, Duration::from_secs(12)).unwrap();
    let worker = OutboxWorker::new(Store::new(worker_pool.clone()), transport, policy);
    fixture.lose_next_a.store(true, Ordering::SeqCst);
    assert_eq!(worker.run_once_for("orders-a", 8).await.unwrap(), 2);
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        snapshot(wrong_id).await,
        ("dead".into(), 1, wrong.id(), wrong.to_vec().unwrap())
    );
    assert_eq!(
        snapshot(pending_id).await,
        ("ready".into(), 1, pending.id(), persisted_bytes.clone())
    );

    tokio::time::sleep(retry_delay).await;
    assert_eq!(worker.run_once_for("orders-a", 8).await.unwrap(), 1);
    assert_eq!(
        snapshot(pending_id).await,
        ("completed".into(), 2, pending.id(), persisted_bytes)
    );
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 3);
    assert_eq!(local_count().await, 1);
    {
        let accepted = fixture.accepted.lock().unwrap();
        let [_, first, retry] = accepted.as_slice() else {
            panic!("expected one routed send and two durable attempts");
        };
        assert_eq!(first.request.topic, A);
        assert_eq!(first.request.messages.len(), 1);
        assert_wire(&first.request.messages[0], &pending, "tenant-a", "");
        assert_eq!(first.request, retry.request);
        assert_ne!(first.assigned_ids, retry.assigned_ids);
    }
    drop(worker);
    stop.send(()).unwrap();
    timeout(Duration::from_secs(8), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    worker_pool.close().await;
    pool.close().await;
}

#[tokio::test]
async fn ordered_publish_projects_only_the_configured_native_key() {
    let fixture = Fixture::default();
    let (channel, stop, server) = serve(&fixture).await;
    let b = Publisher::new(channel, B, "tenant-b", "Bearer local-b".parse().unwrap()).unwrap();
    let ordered = b.clone().with_ordering_key_selector(|envelope| {
        let order = envelope.decode::<OrderPlaced>().ok()?;
        (order.0 == "select").then(|| "configured-order".to_owned())
    });
    let selected = envelope(4, "select");
    let fallback = envelope(5, "fallback");
    let grouped = selected
        .clone()
        .with_dispatch(Dispatch::resolved(Some(GroupId::new("native-group")), None))
        .unwrap();
    let empty_group = selected
        .clone()
        .with_dispatch(Dispatch::resolved(Some(GroupId::new("")), None))
        .unwrap();
    let transport_key = fallback
        .clone()
        .with_dispatch(Dispatch::resolved(None, Some("unsupported-key".into())))
        .unwrap();
    assert_eq!(
        b.publish("tenant-b", &grouped, None).await,
        Err(PublishError::Invalid)
    );
    assert_eq!(
        ordered.publish("tenant-b", &transport_key, None).await,
        Err(PublishError::Invalid)
    );
    assert_eq!(
        ordered
            .publish_batch(
                "tenant-b",
                &[grouped.clone(), selected.clone()],
                Some("mapper-order"),
            )
            .await,
        Err(PublishError::Invalid)
    );
    assert_eq!(fixture.accepted.lock().unwrap().len(), 0);
    for (envelope, fallback, expected) in [
        (&grouped, Some("mapper-order"), "native-group"),
        (&selected, Some("mapper-order"), "configured-order"),
        (&fallback, Some("mapper-order"), "mapper-order"),
        (&fallback, None, ""),
        (&empty_group, Some("mapper-order"), ""),
    ] {
        ordered
            .publish("tenant-b", envelope, fallback)
            .await
            .unwrap();
        let accepted = fixture.accepted.lock().unwrap();
        let observed = accepted.last().unwrap();
        assert_wire(
            &observed.request.messages[0],
            envelope,
            "tenant-b",
            expected,
        );
    }
    assert_eq!(fixture.accepted.lock().unwrap().len(), 5);
    println!(
        "group, configured selector, mapper fallback, unkeyed and explicit-empty cases reached the native wire; heterogeneous batches and unsupported partition keys made no RPC"
    );
    drop(ordered);
    drop(b);
    stop.send(()).unwrap();
    timeout(Duration::from_secs(8), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}
