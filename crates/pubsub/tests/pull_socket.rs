//! Loopback Google Subscriber protocol fixture with a real PostgreSQL inbox.
#![allow(clippy::unwrap_used)]

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_postgres::{HandlerFailure, RetryPolicy, Store, Worker};
use raddle_pubsub::{Code, Custody, DeliveryReport, Endpoint, Publisher, Subscriber};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::time::timeout;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use tonic::{Request, Response, Status};

#[allow(dead_code, missing_docs, clippy::all)]
mod protocol {
    tonic::include_proto!("google.pubsub.v1");
}

use protocol::subscriber_server::{Subscriber as Broker, SubscriberServer};
use protocol::{
    AcknowledgeRequest, ModifyAckDeadlineRequest, PubsubMessage, PullRequest, PullResponse,
    ReceivedMessage,
};

const A: &str = "projects/orders-alpha/subscriptions/incoming";
const B: &str = "projects/orders-beta/subscriptions/incoming";
const PUBLISH_TOPIC: &str = "projects/orders-alpha/topics/orders";
const NATIVE_TYPE: &str = "application/vnd.raddle.envelope+json";

#[derive(Deserialize, Serialize)]
struct Order {
    name: String,
}

impl WireMessage for Order {
    const NAME: &'static str = "pubsub.order";
    const VERSION: u32 = 1;
}

struct Queued {
    message: PubsubMessage,
    attempt: i32,
}

#[derive(Default)]
struct State {
    pending: HashMap<String, VecDeque<Queued>>,
    in_flight: HashMap<String, (String, Queued)>,
    acknowledged: Vec<(String, String, i32)>,
    retry_requested: Vec<(String, String, i32)>,
    next_token: u32,
    next_publication: u32,
    lose_ack_for_b: bool,
}

#[derive(Clone)]
struct Fixture {
    state: Arc<Mutex<State>>,
    pool: PgPool,
}

impl Fixture {
    fn enqueue(&self, subscription: &str, message_id: &str, name: &str) {
        let message = PubsubMessage {
            message_id: message_id.into(),
            data: serde_json::to_vec(&Order { name: name.into() }).unwrap(),
            publish_time: Some(prost_types::Timestamp {
                seconds: 1_800_000_000,
                nanos: 23,
            }),
            attributes: BTreeMap::from([
                ("tenant".into(), "forged".into()),
                ("subscription".into(), B.into()),
                ("id".into(), "publisher-selected-id".into()),
                ("destination".into(), "forged-route".into()),
            ]),
            ordering_key: String::new(),
        };
        self.state
            .lock()
            .unwrap()
            .pending
            .entry(subscription.into())
            .or_default()
            .push_back(Queued {
                message,
                attempt: 1,
            });
    }

    fn return_for_retry(&self, subscription: String, mut entry: Queued) {
        entry.attempt += 1;
        self.state
            .lock()
            .unwrap()
            .pending
            .entry(subscription)
            .or_default()
            .push_back(entry);
    }

    #[allow(clippy::result_large_err)]
    fn take(&self, subscription: &str, handles: Vec<String>) -> Result<Queued, Status> {
        let [token] = handles.as_slice() else {
            return Err(Status::invalid_argument(
                "exactly one settlement handle required",
            ));
        };
        let mut state = self.state.lock().unwrap();
        let Some((name, _)) = state.in_flight.get(token) else {
            return Err(Status::invalid_argument("stale settlement handle"));
        };
        if name != subscription {
            return Err(Status::permission_denied(
                "handle belongs to another subscription",
            ));
        }
        Ok(state.in_flight.remove(token).unwrap().1)
    }
}

#[tonic::async_trait]
impl protocol::publisher_server::Publisher for Fixture {
    async fn publish(
        &self,
        request: Request<protocol::PublishRequest>,
    ) -> Result<Response<protocol::PublishResponse>, Status> {
        if request.get_ref().topic != PUBLISH_TOPIC
            || request
                .metadata()
                .get("authorization")
                .and_then(|value| value.to_str().ok())
                != Some("Bearer local-a")
        {
            return Err(Status::permission_denied(
                "wrong fixture topic or authorization",
            ));
        }
        let mut state = self.state.lock().unwrap();
        let mut message_ids = Vec::new();
        for mut message in request.into_inner().messages {
            assert_eq!(message.ordering_key, "active-order");
            assert_eq!(message.attributes["content-type"], NATIVE_TYPE);
            assert_eq!(message.attributes["tenant-id"], "tenant-a");
            state.next_publication += 1;
            message.message_id = format!("native-{}", state.next_publication);
            message.publish_time = Some(prost_types::Timestamp {
                seconds: 1_800_000_000,
                nanos: 0,
            });
            // A broker/native attribute is not an authenticated Raddle tenant.
            message
                .attributes
                .insert("tenant-id".into(), "tenant-b".into());
            message_ids.push(message.message_id.clone());
            state
                .pending
                .entry(A.into())
                .or_default()
                .push_back(Queued {
                    message,
                    attempt: 1,
                });
        }
        Ok(Response::new(protocol::PublishResponse { message_ids }))
    }
}

#[allow(clippy::result_large_err)]
fn check_request<T>(request: &Request<T>, subscription: &str) -> Result<&'static str, Status> {
    let (tenant, token, routing) = match subscription {
        A => (
            "tenant-a",
            "Bearer local-a",
            "subscription=projects%2Forders-alpha%2Fsubscriptions%2Fincoming",
        ),
        B => (
            "tenant-b",
            "Bearer local-b",
            "subscription=projects%2Forders-beta%2Fsubscriptions%2Fincoming",
        ),
        _ => return Err(Status::not_found("subscription")),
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
        return Err(Status::permission_denied("subscription binding"));
    }
    Ok(tenant)
}

#[tonic::async_trait]
impl Broker for Fixture {
    async fn pull(&self, request: Request<PullRequest>) -> Result<Response<PullResponse>, Status> {
        check_request(&request, &request.get_ref().subscription)?;
        let request = request.into_inner();
        assert_eq!(request.max_messages, 8);
        let mut state = self.state.lock().unwrap();
        let mut received_messages = Vec::new();
        for _ in 0..request.max_messages {
            let Some(entry) = state
                .pending
                .entry(request.subscription.clone())
                .or_default()
                .pop_front()
            else {
                break;
            };
            state.next_token += 1;
            let ack_id = format!("ack-{}", state.next_token);
            received_messages.push(ReceivedMessage {
                ack_id: ack_id.clone(),
                message: Some(entry.message.clone()),
                delivery_attempt: entry.attempt,
            });
            state
                .in_flight
                .insert(ack_id, (request.subscription.clone(), entry));
        }
        Ok(Response::new(PullResponse { received_messages }))
    }

    async fn acknowledge(
        &self,
        request: Request<AcknowledgeRequest>,
    ) -> Result<Response<()>, Status> {
        let tenant = check_request(&request, &request.get_ref().subscription)?;
        let request = request.into_inner();
        let entry = self.take(&request.subscription, request.ack_ids)?;
        let key = if entry
            .message
            .attributes
            .get("content-type")
            .is_some_and(|value| value == NATIVE_TYPE)
        {
            &entry.message.attributes["id"]
        } else {
            &entry.message.message_id
        };
        let present: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT FROM raddle_idempotency AS i
               JOIN raddle_jobs AS j USING (tenant, source, message_id)
               WHERE i.tenant=$1 AND i.key=$2 AND j.destination='orders')",
        )
        .bind(tenant)
        .bind(key)
        .fetch_one(&self.pool)
        .await
        .unwrap();
        assert!(
            present,
            "acknowledgment arrived before committed job and receipt"
        );
        {
            let mut state = self.state.lock().unwrap();
            if request.subscription != B || !std::mem::take(&mut state.lose_ack_for_b) {
                state.acknowledged.push((
                    request.subscription,
                    entry.message.message_id,
                    entry.attempt,
                ));
                return Ok(Response::new(()));
            }
        }
        self.return_for_retry(request.subscription, entry);
        Err(Status::unavailable("fixture lost settlement"))
    }

    async fn modify_ack_deadline(
        &self,
        request: Request<ModifyAckDeadlineRequest>,
    ) -> Result<Response<()>, Status> {
        check_request(&request, &request.get_ref().subscription)?;
        let request = request.into_inner();
        assert_eq!(request.ack_deadline_seconds, 0);
        let entry = self.take(&request.subscription, request.ack_ids)?;
        self.state.lock().unwrap().retry_requested.push((
            request.subscription.clone(),
            entry.message.message_id.clone(),
            entry.attempt,
        ));
        self.return_for_retry(request.subscription, entry);
        Ok(Response::new(()))
    }
}

fn assert_report(
    report: &DeliveryReport,
    message_id: &str,
    custody: Custody,
    settlement: Result<(), Code>,
) {
    assert_eq!(report.message_id.as_deref(), Some(message_id));
    assert_eq!(report.custody, custody);
    assert_eq!(report.settlement, settlement);
}

#[tokio::test]
#[ignore = "requires a fresh local PostgreSQL cluster via RADDLE_PUBSUB_TEST_PG_SOCKET"]
async fn pull_commits_before_ack_and_redelivery_preserves_independent_custody() {
    let socket = std::env::var("RADDLE_PUBSUB_TEST_PG_SOCKET").unwrap();
    let pool = PgPoolOptions::new()
        .max_connections(8)
        .connect_with(
            PgConnectOptions::new()
                .socket(socket)
                .username(&std::env::var("USER").unwrap())
                .database("postgres"),
        )
        .await
        .unwrap();
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    sqlx::query("CREATE TABLE applied_orders (tenant text, name text, PRIMARY KEY (tenant, name))")
        .execute(&pool)
        .await
        .unwrap();
    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    worker
        .handle::<Order, _>("orders", Codecs::default(), |order, scope| {
            Box::pin(async move {
                let tenant = scope.tenant().ok_or(HandlerFailure::Reject)?.to_owned();
                sqlx::query("INSERT INTO applied_orders VALUES ($1, $2)")
                    .bind(tenant)
                    .bind(order.name)
                    .execute(scope.connection())
                    .await
                    .map_err(|_| HandlerFailure::Retry)?;
                Ok(())
            })
        })
        .unwrap();
    let fixture = Fixture {
        state: Arc::default(),
        pool: pool.clone(),
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel();
    let broker = fixture.clone();
    let task = tokio::spawn(async move {
        Server::builder()
            .add_service(SubscriberServer::new(broker.clone()))
            .add_service(protocol::publisher_server::PublisherServer::new(broker))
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
    let mut a =
        Subscriber::<Order>::new(channel.clone(), A, "tenant-a", "orders", store.clone()).unwrap();
    let mut b =
        Subscriber::<Order>::new(channel.clone(), B, "tenant-b", "orders", store.clone()).unwrap();
    let auth_a = "Bearer local-a".parse().unwrap();
    let auth_b = "Bearer local-b".parse().unwrap();
    assert!(matches!(
        a.receive_once(Some(&auth_b)).await,
        Err(raddle_pubsub::Error::Pull(Code::PermissionDenied))
    ));

    fixture.enqueue(A, "anchor", "first-order");
    let initial = a.receive_once(Some(&auth_a)).await.unwrap();
    assert_eq!(initial.len(), 1);
    assert_report(&initial[0], "anchor", Custody::Committed, Ok(()));
    // A's only pending slot is occupied by the anchor.
    store.set_capacity("tenant-a", 1).await.unwrap();

    fixture.enqueue(A, "same-provider-id", "alpha-order");
    fixture.enqueue(A, "anchor", "first-order");
    fixture.enqueue(B, "same-provider-id", "beta-order");
    fixture.state.lock().unwrap().lose_ack_for_b = true;
    let (a_reports, b_reports) =
        tokio::join!(a.receive_once(Some(&auth_a)), b.receive_once(Some(&auth_b)));
    let a_reports = a_reports.unwrap();
    let b_reports = b_reports.unwrap();
    assert_eq!(a_reports.len(), 2);
    assert_report(
        &a_reports[0],
        "same-provider-id",
        Custody::Unavailable,
        Ok(()),
    );
    assert_report(&a_reports[1], "anchor", Custody::Committed, Ok(()));
    assert_eq!(b_reports.len(), 1);
    assert_report(
        &b_reports[0],
        "same-provider-id",
        Custody::Committed,
        Err(Code::Unavailable),
    );
    let failed_receipts: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM raddle_idempotency WHERE tenant='tenant-a' AND key='same-provider-id'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(failed_receipts, 0);
    assert_eq!(worker.run_once(8).await.unwrap(), 2);
    let (a_reports, b_reports) =
        tokio::join!(a.receive_once(Some(&auth_a)), b.receive_once(Some(&auth_b)));
    for reports in [a_reports.unwrap(), b_reports.unwrap()] {
        assert_eq!(reports.len(), 1);
        assert_report(&reports[0], "same-provider-id", Custody::Committed, Ok(()));
    }
    assert_eq!(worker.run_once(8).await.unwrap(), 1);
    assert!(b.receive_once(Some(&auth_b)).await.unwrap().is_empty());

    let jobs: Vec<(uuid::Uuid, String, String, String, Vec<u8>)> = sqlx::query_as(
        "SELECT message_id, tenant, destination, status, envelope FROM raddle_jobs ORDER BY tenant, sequence",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(jobs.len(), 3);
    assert_ne!(jobs[1].0, jobs[2].0);
    for ((id, tenant, destination, status, bytes), (expected_tenant, provider_id)) in
        jobs.iter().zip([
            ("tenant-a", "anchor"),
            ("tenant-a", "same-provider-id"),
            ("tenant-b", "same-provider-id"),
        ])
    {
        let envelope = Envelope::from_slice(bytes, Default::default()).unwrap();
        assert_eq!(*id, envelope.id());
        assert_eq!(tenant, expected_tenant);
        assert_eq!(destination, "orders");
        assert_eq!(status, "completed");
        assert_eq!(envelope.headers()["pubsub-message-id"], provider_id);
    }
    let applied: Vec<(String, String)> =
        sqlx::query_as("SELECT tenant, name FROM applied_orders ORDER BY name")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        applied,
        [
            ("tenant-a".into(), "alpha-order".into()),
            ("tenant-b".into(), "beta-order".into()),
            ("tenant-a".into(), "first-order".into()),
        ]
    );

    fixture.enqueue(B, "same-provider-id", "different-order");
    let conflict = b.receive_once(Some(&auth_b)).await.unwrap();
    assert_report(&conflict[0], "same-provider-id", Custody::Conflict, Ok(()));
    assert_eq!(worker.run_once(8).await.unwrap(), 0);
    {
        let state = fixture.state.lock().unwrap();
        assert!(state.in_flight.is_empty());
        assert_eq!(
            state.retry_requested,
            [
                (A.into(), "same-provider-id".into(), 1),
                (B.into(), "same-provider-id".into(), 1),
            ]
        );
        assert!(
            state
                .acknowledged
                .contains(&(A.into(), "same-provider-id".into(), 2))
        );
        assert!(
            state
                .acknowledged
                .contains(&(B.into(), "same-provider-id".into(), 2))
        );
        assert_eq!(state.acknowledged.len(), 4);
    }
    // Consume exactly what the shipping Publisher puts on the broker protocol.
    // Provider publication IDs differ even when a retry sends the same original.
    let mut native = a.with_native_envelopes();
    let publisher = Publisher::new(channel, PUBLISH_TOPIC, "tenant-a", auth_a.clone()).unwrap();
    let original = Envelope::encode(&Order {
        name: "native-order".into(),
    })
    .unwrap()
    .with_header("tenant-id".into(), "publisher-claim".into())
    .unwrap();
    for expected in ["native-1", "native-2"] {
        let receipt = publisher
            .publish("tenant-a", &original, Some("active-order"))
            .await
            .unwrap();
        assert_eq!(receipt.message_id, expected);
        let reports = native.receive_once(Some(&auth_a)).await.unwrap();
        assert_eq!(reports.len(), 1);
        assert_report(&reports[0], expected, Custody::Committed, Ok(()));
    }
    assert_eq!(worker.run_once(8).await.unwrap(), 1);
    let corrected = original
        .rebody(
            &Order {
                name: "different-native-order".into(),
            },
            Default::default(),
        )
        .unwrap();
    publisher
        .publish("tenant-a", &corrected, Some("active-order"))
        .await
        .unwrap();
    let reports = native.receive_once(Some(&auth_a)).await.unwrap();
    assert_report(&reports[0], "native-3", Custody::Conflict, Ok(()));
    assert_eq!(worker.run_once(8).await.unwrap(), 0);
    let native_jobs: Vec<(String, String, Vec<u8>)> = sqlx::query_as(
        "SELECT tenant, status, envelope FROM raddle_jobs WHERE source LIKE 'pubsub.native.%' AND message_id=$1"
    ).bind(original.id()).fetch_all(&pool).await.unwrap();
    assert_eq!(
        native_jobs,
        [(
            "tenant-a".into(),
            "completed".into(),
            original.to_vec().unwrap()
        )]
    );
    let handled: Vec<(String, String)> =
        sqlx::query_as("SELECT tenant, name FROM applied_orders WHERE name LIKE '%native-order'")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(handled, [("tenant-a".into(), "native-order".into())]);
    println!(
        "native Publish -> Pull -> committed handler; two provider IDs coalesced under original identity; altered body refused"
    );
    drop(native);
    drop(publisher);
    drop(b);
    stop.send(()).unwrap();
    timeout(Duration::from_secs(8), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    pool.close().await;
}
