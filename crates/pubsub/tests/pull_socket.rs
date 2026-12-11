//! Loopback Google Subscriber protocol fixture with a real PostgreSQL inbox.
#![allow(clippy::unwrap_used)]

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{Stream, StreamExt, stream};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_postgres::{HandlerFailure, RetryPolicy, Store, Worker};
use raddle_pubsub::{
    Channel, Code, Custody, DeliveryReport, Endpoint, Failure, InlineDisposition, InlineOutcome,
    NativeDeadLetter, PublishError, Publisher, Subscriber,
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use tokio::net::TcpListener;
use tokio::sync::{Notify, oneshot};
use tokio::time::timeout;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use tonic::{Request, Response, Status, Streaming};

#[path = "pull_socket/grouped_execution.rs"]
mod grouped_execution;

#[allow(dead_code, missing_docs, clippy::all)]
mod protocol {
    tonic::include_proto!("google.pubsub.v1");
}

use protocol::subscriber_server::{Subscriber as Broker, SubscriberServer};
use protocol::{
    AcknowledgeRequest, ModifyAckDeadlineRequest, PubsubMessage, PullRequest, PullResponse,
    ReceivedMessage, StreamingPullRequest, StreamingPullResponse,
};

const PUBLISH_TOPIC: &str = "projects/orders-alpha/topics/outbound";
const DLQ_TOPIC: &str = "projects/orders-alpha/topics/terminal";
const NATIVE_TYPE: &str = "application/vnd.raddle.envelope+json";
const A: &str = "projects/orders-alpha/subscriptions/incoming";
const B: &str = "projects/orders-beta/subscriptions/incoming";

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
    lose_ack_for_b: bool,
    lose_stream_ack_for: Option<String>,
    stream_client_ids: Vec<String>,
    next_publication: u32,
    terminal: Option<TerminalFixture>,
    grouped_destination: Option<&'static str>,
}

struct TerminalFixture {
    source_message: String,
    reject: bool,
    copies: Vec<PubsubMessage>,
}

#[derive(Clone)]
struct Fixture {
    state: Arc<Mutex<State>>,
    pool: PgPool,
    disconnect: Arc<Notify>,
    stream_closed: Arc<Notify>,
}

impl Fixture {
    fn enqueue(&self, subscription: &str, message_id: &str, name: &str) {
        self.enqueue_keyed(subscription, message_id, name, "");
    }

    fn enqueue_keyed(&self, subscription: &str, message_id: &str, name: &str, key: &str) {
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
            ordering_key: key.into(),
        };
        self.enqueue_message(subscription, message);
    }

    fn enqueue_message(&self, subscription: &str, message: PubsubMessage) {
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

    fn take_messages(&self, subscription: &str, limit: i64) -> Vec<ReceivedMessage> {
        let mut state = self.state.lock().unwrap();
        let mut received = Vec::new();
        for _ in 0..limit {
            let Some(entry) = state
                .pending
                .entry(subscription.into())
                .or_default()
                .pop_front()
            else {
                break;
            };
            state.next_token += 1;
            let ack_id = format!("ack-{}", state.next_token);
            received.push(ReceivedMessage {
                ack_id: ack_id.clone(),
                message: Some(entry.message.clone()),
                delivery_attempt: entry.attempt,
            });
            state.in_flight.insert(ack_id, (subscription.into(), entry));
        }
        received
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

struct NotifyOnDrop(Arc<Notify>);

impl Drop for NotifyOnDrop {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

#[tonic::async_trait]
impl protocol::publisher_server::Publisher for Fixture {
    async fn publish(
        &self,
        request: Request<protocol::PublishRequest>,
    ) -> Result<Response<protocol::PublishResponse>, Status> {
        if request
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
        if request.get_ref().topic == DLQ_TOPIC {
            assert_eq!(
                request
                    .metadata()
                    .get("x-goog-request-params")
                    .unwrap()
                    .to_str()
                    .unwrap(),
                "topic=projects%2Forders-alpha%2Ftopics%2Fterminal"
            );
            let terminal = state
                .terminal
                .as_mut()
                .ok_or_else(|| Status::not_found("terminal"))?;
            if terminal.reject {
                return Err(Status::permission_denied(
                    "fixture terminal publish refused",
                ));
            }
            let [message]: [PubsubMessage; 1] = request.into_inner().messages.try_into().unwrap();
            assert!(message.message_id.is_empty());
            assert!(message.publish_time.is_none());
            terminal.copies.push(message);
            return Ok(Response::new(protocol::PublishResponse {
                message_ids: vec!["confirmed-terminal".into()],
            }));
        }
        if request.get_ref().topic != PUBLISH_TOPIC {
            return Err(Status::not_found("fixture topic"));
        }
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

type ResponseStream = Pin<Box<dyn Stream<Item = Result<StreamingPullResponse, Status>> + Send>>;

#[tonic::async_trait]
impl Broker for Fixture {
    async fn pull(&self, request: Request<PullRequest>) -> Result<Response<PullResponse>, Status> {
        check_request(&request, &request.get_ref().subscription)?;
        let request = request.into_inner();
        assert!(matches!(request.max_messages, 1 | 8));
        let received_messages =
            self.take_messages(&request.subscription, i64::from(request.max_messages));
        Ok(Response::new(PullResponse { received_messages }))
    }

    async fn streaming_pull(
        &self,
        mut request: Request<Streaming<StreamingPullRequest>>,
    ) -> Result<Response<ResponseStream>, Status> {
        let opening = request
            .get_mut()
            .message()
            .await?
            .ok_or_else(|| Status::invalid_argument("opening frame required"))?;
        check_request(&request, &opening.subscription)?;
        assert!(request.metadata().get("grpc-timeout").is_none());
        assert_eq!(opening.stream_ack_deadline_seconds, 30);
        assert_eq!(opening.max_outstanding_messages, 8);
        assert_eq!(opening.max_outstanding_bytes, 8 * 1024 * 1024);
        assert!(!opening.client_id.is_empty());
        let first = {
            let mut state = self.state.lock().unwrap();
            state.stream_client_ids.push(opening.client_id);
            state.stream_client_ids.len() == 1
        };
        // One response can cross a flow threshold before the broker pauses.
        let response = StreamingPullResponse {
            received_messages: self
                .take_messages(&opening.subscription, opening.max_outstanding_messages + 1),
        };
        let mut inbound = request.into_inner();
        let disconnect = Arc::clone(&self.disconnect);
        let closed = (!first).then(|| NotifyOnDrop(Arc::clone(&self.stream_closed)));
        let end = async move {
            let _closed = closed;
            if first {
                tokio::select! {
                    () = disconnect.notified() => Err(Status::unavailable("fixture stream disconnected")),
                    message = inbound.message() => panic!("unexpected end or client message on active stream: {message:?}"),
                }
            } else {
                assert!(matches!(inbound.message().await, Ok(None) | Err(_)));
                Err(Status::cancelled("fixture stream closed"))
            }
        };
        // A control-only response can precede real deliveries.
        let frames = stream::iter([Ok(StreamingPullResponse::default()), Ok(response)]);
        Ok(Response::new(Box::pin(frames.chain(stream::once(end)))))
    }

    async fn acknowledge(
        &self,
        request: Request<AcknowledgeRequest>,
    ) -> Result<Response<()>, Status> {
        let tenant = check_request(&request, &request.get_ref().subscription)?;
        let request = request.into_inner();
        let entry = self.take(&request.subscription, request.ack_ids)?;
        {
            let mut state = self.state.lock().unwrap();
            if let Some(terminal) = &state.terminal
                && entry.message.message_id == terminal.source_message
            {
                assert_eq!(
                    terminal.copies.len(),
                    1,
                    "source ACK must follow a confirmed terminal copy"
                );
                assert_eq!(terminal.copies[0].data, entry.message.data);
                state.acknowledged.push((
                    request.subscription,
                    entry.message.message_id,
                    entry.attempt,
                ));
                return Ok(Response::new(()));
            }
        }
        let grouped_destination = self.state.lock().unwrap().grouped_destination;
        let present: bool = if let Some(destination) = grouped_destination {
            sqlx::query_scalar(
                "SELECT EXISTS (SELECT FROM raddle_grouping_receipts AS r
                   JOIN raddle_jobs AS j ON j.id=r.job_id AND j.tenant=r.tenant
                    WHERE r.tenant=$1 AND r.root_id=$2 AND j.destination=$3
                        AND j.grouping_domain IS NOT NULL AND r.original=$4)",
            )
            .bind(tenant)
            .bind(
                entry.message.attributes["id"]
                    .parse::<uuid::Uuid>()
                    .unwrap(),
            )
            .bind(destination)
            .bind(&entry.message.data)
            .fetch_one(&self.pool)
            .await
            .unwrap()
        } else {
            sqlx::query_scalar(
                "SELECT EXISTS (SELECT FROM raddle_idempotency AS i
                   JOIN raddle_jobs AS j USING (tenant, source, message_id)
                   WHERE i.tenant=$1 AND i.key=$2 AND j.destination='orders')",
            )
            .bind(tenant)
            .bind(&entry.message.message_id)
            .fetch_one(&self.pool)
            .await
            .unwrap()
        };
        assert!(
            present,
            "acknowledgment arrived before committed job and receipt"
        );
        let lose_stream_ack = entry.attempt == 1
            && self.state.lock().unwrap().lose_stream_ack_for.as_deref()
                == Some(entry.message.message_id.as_str());
        if lose_stream_ack {
            // Custody is visible, but this delivery's ack is not accepted before
            // the stream disconnects. The fixture permits broker redelivery.
            self.return_for_retry(request.subscription, entry);
            self.disconnect.notify_one();
            return Err(Status::unavailable("fixture lost stream settlement"));
        }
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

async fn database(name: &str) -> (PgPool, Store) {
    let socket = std::env::var("RADDLE_PUBSUB_TEST_PG_SOCKET").unwrap();
    let pool = PgPoolOptions::new()
        .max_connections(8)
        .connect_with(
            PgConnectOptions::new()
                .socket(socket)
                .username(&std::env::var("USER").unwrap())
                .database(name),
        )
        .await
        .unwrap();
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    (pool, store)
}

async fn serve(
    pool: &PgPool,
) -> (
    Fixture,
    Channel,
    oneshot::Sender<()>,
    tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
) {
    let fixture = Fixture {
        state: Arc::default(),
        pool: pool.clone(),
        disconnect: Arc::default(),
        stream_closed: Arc::default(),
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
    (fixture, channel, stop, task)
}

#[tokio::test]
#[ignore = "requires a fresh local PostgreSQL cluster via RADDLE_PUBSUB_TEST_PG_SOCKET"]
async fn pull_commits_before_ack_and_redelivery_preserves_independent_custody() {
    let (pool, store) = database("postgres").await;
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
    let (fixture, channel, stop, task) = serve(&pool).await;
    let mut a =
        Subscriber::<Order>::new(channel.clone(), A, "tenant-a", "orders", store.clone()).unwrap();
    let mut b = Subscriber::<Order>::new(channel, B, "tenant-b", "orders", store.clone()).unwrap();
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
    drop(a);
    drop(b);
    stop.send(()).unwrap();
    timeout(Duration::from_secs(8), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    pool.close().await;
}

#[tokio::test]
#[ignore = "requires PostgreSQL database streaming via RADDLE_PUBSUB_TEST_PG_SOCKET"]
async fn streaming_pull_reopens_after_disconnect_and_closes_when_idle() {
    let (pool, store) = database("streaming").await;
    let (fixture, channel, stop, task) = serve(&pool).await;
    let mut subscriber = Subscriber::<Order>::new(channel, A, "tenant-a", "orders", store).unwrap();
    let auth = "Bearer local-a".parse().unwrap();
    let wrong_auth = "Bearer local-b".parse().unwrap();
    assert!(matches!(
        subscriber.open_stream(Some(&wrong_auth)).await,
        Err(raddle_pubsub::Error::Stream(Code::PermissionDenied))
    ));
    fixture.enqueue(A, "stream-positive", "first-order");
    fixture.enqueue(A, "stream-retry", "second-order");
    fixture.state.lock().unwrap().lose_stream_ack_for = Some("stream-retry".into());
    for index in 0..7 {
        fixture.enqueue(A, &format!("stream-extra-{index}"), "extra-order");
    }

    let mut session = subscriber.open_stream(Some(&auth)).await.unwrap();
    let reports = timeout(Duration::from_secs(10), session.receive_next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(reports.len(), 9);
    assert_report(&reports[0], "stream-positive", Custody::Committed, Ok(()));
    assert_report(
        &reports[1],
        "stream-retry",
        Custody::Committed,
        Err(Code::Unavailable),
    );
    for (index, report) in reports[2..].iter().enumerate() {
        assert_report(
            report,
            &format!("stream-extra-{index}"),
            Custody::Committed,
            Ok(()),
        );
    }
    assert!(matches!(
        timeout(Duration::from_secs(8), session.receive_next())
            .await
            .unwrap(),
        Err(raddle_pubsub::Error::Stream(Code::Unavailable))
    ));
    drop(session);

    let rows = || async {
        sqlx::query_as::<_, (String, uuid::Uuid, String, String)>(
            "SELECT i.key, j.message_id, j.tenant, j.destination FROM raddle_idempotency AS i
             JOIN raddle_jobs AS j USING (tenant, source, message_id) ORDER BY i.key",
        )
        .fetch_all(&pool)
        .await
        .unwrap()
    };
    let original = rows().await;
    assert_eq!(original.len(), 9);
    for (_, _, tenant, destination) in &original {
        assert_eq!(
            (tenant.as_str(), destination.as_str()),
            ("tenant-a", "orders")
        );
    }

    let mut reopened = subscriber.open_stream(Some(&auth)).await.unwrap();
    let reports = timeout(Duration::from_secs(10), reopened.receive_next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(reports.len(), 1);
    assert_report(&reports[0], "stream-retry", Custody::Committed, Ok(()));
    assert_eq!(rows().await, original);
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM raddle_jobs")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 9);

    assert!(
        timeout(Duration::from_millis(100), reopened.receive_next())
            .await
            .is_err()
    );
    // The broker must still see an active stream until its owner drops it.
    assert!(
        timeout(Duration::from_millis(100), fixture.stream_closed.notified())
            .await
            .is_err()
    );
    drop(reopened);
    timeout(Duration::from_secs(5), fixture.stream_closed.notified())
        .await
        .unwrap();
    {
        let state = fixture.state.lock().unwrap();
        let [first, second] = state.stream_client_ids.as_slice() else {
            panic!("expected exactly two authenticated streaming sessions");
        };
        assert_eq!(first, second);
        assert_eq!(state.next_token, 10);
        assert!(state.in_flight.is_empty());
        assert_eq!(state.acknowledged.len(), 9);
        assert!(
            state
                .acknowledged
                .contains(&(A.into(), "stream-positive".into(), 1))
        );
        assert!(
            state
                .acknowledged
                .contains(&(A.into(), "stream-retry".into(), 2))
        );
    }
    drop(subscriber);
    stop.send(()).unwrap();
    timeout(Duration::from_secs(8), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    pool.close().await;
}

#[tokio::test]
#[ignore = "requires a fresh disposable PostgreSQL database via RADDLE_PUBSUB_TEST_PG_SOCKET"]
async fn streaming_ordered_custody_defers_same_key_when_predecessor_ack_is_lost() {
    let (pool, store) = database("ordering").await;
    let (fixture, channel, stop, task) = serve(&pool).await;
    let mut subscriber = Subscriber::<Order>::new(channel, A, "tenant-a", "orders", store)
        .unwrap()
        .with_ordered_custody();
    let auth = "Bearer local-a".parse().unwrap();
    fixture.state.lock().unwrap().lose_stream_ack_for = Some("stream-retry".into());
    fixture.enqueue_keyed(A, "stream-retry", "head", "held-key");
    fixture.enqueue_keyed(A, "follower", "follower", "held-key");
    fixture.enqueue_keyed(A, "neighbor", "neighbor", "independent-key");
    let mut stream = subscriber.open_stream(Some(&auth)).await.unwrap();
    let reports = timeout(Duration::from_secs(10), stream.receive_next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(reports.len(), 3);
    assert_report(
        &reports[0],
        "stream-retry",
        Custody::Committed,
        Err(Code::Unavailable),
    );
    assert_report(&reports[1], "follower", Custody::Deferred, Ok(()));
    assert_report(&reports[2], "neighbor", Custody::Committed, Ok(()));
    let rows = || async {
        sqlx::query_scalar::<_, String>("SELECT key FROM raddle_idempotency ORDER BY key")
            .fetch_all(&pool)
            .await
            .unwrap()
    };
    assert_eq!(rows().await, ["neighbor", "stream-retry"]);
    assert!(matches!(
        timeout(Duration::from_secs(8), stream.receive_next())
            .await
            .unwrap(),
        Err(raddle_pubsub::Error::Stream(Code::Unavailable))
    ));
    drop(stream);

    let mut reopened = subscriber.open_stream(Some(&auth)).await.unwrap();
    let reports = timeout(Duration::from_secs(10), reopened.receive_next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(reports.len(), 2);
    assert_report(&reports[0], "stream-retry", Custody::Committed, Ok(()));
    assert_report(&reports[1], "follower", Custody::Committed, Ok(()));
    assert_eq!(rows().await, ["follower", "neighbor", "stream-retry"]);
    {
        let state = fixture.state.lock().unwrap();
        assert_eq!(state.retry_requested, [(A.into(), "follower".into(), 1)]);
        assert_eq!(
            state.acknowledged,
            [
                (A.into(), "neighbor".into(), 1),
                (A.into(), "stream-retry".into(), 2),
                (A.into(), "follower".into(), 2),
            ]
        );
    }
    drop(reopened);
    timeout(Duration::from_secs(8), fixture.stream_closed.notified())
        .await
        .unwrap();
    drop(subscriber);
    stop.send(()).unwrap();
    timeout(Duration::from_secs(8), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    pool.close().await;
    println!(
        "an unconfirmed head ACK deferred same-key custody while an unrelated key committed; reopen acknowledged head then follower with three unique receipts"
    );
}

#[tokio::test]
#[ignore = "requires a fresh ordering_application PostgreSQL database via RADDLE_PUBSUB_TEST_PG_SOCKET"]
async fn streaming_ordered_custody_applies_follower_once_after_predecessor_ack_recovers() {
    let (pool, store) = database("ordering_application").await;
    sqlx::query("CREATE TABLE applied_orders (message_id uuid PRIMARY KEY, tenant text NOT NULL, name text NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    worker
        .handle::<Order, _>("orders", Codecs::default(), |order, scope| {
            Box::pin(async move {
                let original = scope
                    .envelope()
                    .map_err(|_| HandlerFailure::Reject)?
                    .ok_or(HandlerFailure::Reject)?
                    .id();
                let tenant = scope.tenant().ok_or(HandlerFailure::Reject)?.to_owned();
                sqlx::query("INSERT INTO applied_orders VALUES ($1, $2, $3)")
                    .bind(original)
                    .bind(tenant)
                    .bind(order.name)
                    .execute(scope.connection())
                    .await
                    .map_err(|_| HandlerFailure::Retry)?;
                Ok(())
            })
        })
        .unwrap();
    let (fixture, channel, stop, task) = serve(&pool).await;
    let mut subscriber = Subscriber::<Order>::new(channel, A, "tenant-a", "orders", store)
        .unwrap()
        .with_ordered_custody();
    let auth = "Bearer local-a".parse().unwrap();
    let run_id = uuid::Uuid::new_v4().simple();
    let head = format!("head-{run_id}");
    let follower = format!("follower-{run_id}");
    let neighbor = format!("neighbor-{run_id}");
    fixture.state.lock().unwrap().lose_stream_ack_for = Some(head.clone());
    fixture.enqueue_keyed(A, &head, "head", "held-key");
    fixture.enqueue_keyed(A, &follower, "follower", "held-key");
    fixture.enqueue_keyed(A, &neighbor, "neighbor", "independent-key");
    let mut stream = subscriber.open_stream(Some(&auth)).await.unwrap();
    let reports = timeout(Duration::from_secs(10), stream.receive_next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(reports.len(), 3);
    assert_report(
        &reports[0],
        &head,
        Custody::Committed,
        Err(Code::Unavailable),
    );
    assert_report(&reports[1], &follower, Custody::Deferred, Ok(()));
    assert_report(&reports[2], &neighbor, Custody::Committed, Ok(()));
    let rows = || async {
        sqlx::query_as::<_, (String, uuid::Uuid, uuid::Uuid)>(
            "SELECT i.key, j.id, j.message_id FROM raddle_idempotency AS i
             FULL JOIN raddle_jobs AS j USING (tenant, source, message_id) ORDER BY i.key",
        )
        .fetch_all(&pool)
        .await
        .unwrap()
    };
    let effects = || async {
        sqlx::query_as::<_, (uuid::Uuid, String, String)>(
            "SELECT message_id, tenant, name FROM applied_orders ORDER BY name",
        )
        .fetch_all(&pool)
        .await
        .unwrap()
    };
    let before = rows().await;
    let [
        (head_key, head_job, head_original),
        (neighbor_key, _, neighbor_original),
    ] = before.as_slice()
    else {
        panic!("only the head and independent key may have custody");
    };
    assert_eq!(head_key, &head);
    assert_eq!(neighbor_key, &neighbor);
    assert!(matches!(
        timeout(Duration::from_secs(8), stream.receive_next())
            .await
            .unwrap(),
        Err(raddle_pubsub::Error::Stream(Code::Unavailable))
    ));
    drop(stream);

    // Durable jobs can execute even though the head's broker ACK is unresolved.
    assert_eq!(worker.run_once(8).await.unwrap(), 2);
    let head_effect = (*head_original, "tenant-a".to_owned(), "head".to_owned());
    let neighbor_effect = (
        *neighbor_original,
        "tenant-a".to_owned(),
        "neighbor".to_owned(),
    );
    assert_eq!(
        effects().await,
        [head_effect.clone(), neighbor_effect.clone()]
    );
    {
        let state = fixture.state.lock().unwrap();
        assert_eq!(state.acknowledged, [(A.into(), neighbor.clone(), 1)]);
        assert_eq!(state.retry_requested, [(A.into(), follower.clone(), 1)]);
    }

    let mut reopened = subscriber.open_stream(Some(&auth)).await.unwrap();
    let reports = timeout(Duration::from_secs(10), reopened.receive_next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(reports.len(), 2);
    assert_report(&reports[0], &head, Custody::Committed, Ok(()));
    assert_report(&reports[1], &follower, Custody::Committed, Ok(()));
    let after = rows().await;
    let [
        (follower_key, follower_job, follower_original),
        known_head,
        known_neighbor,
    ] = after.as_slice()
    else {
        panic!("expected the two existing jobs and one new follower job");
    };
    assert_eq!(follower_key, &follower);
    assert_eq!(known_head, &before[0]);
    assert_eq!(known_neighbor, &before[1]);
    {
        let state = fixture.state.lock().unwrap();
        assert_eq!(state.retry_requested, [(A.into(), follower.clone(), 1)]);
        assert_eq!(
            state.acknowledged,
            [
                (A.into(), neighbor, 1),
                (A.into(), head, 2),
                (A.into(), follower, 2),
            ]
        );
    }
    assert_eq!(worker.run_once(8).await.unwrap(), 1);
    assert_eq!(worker.run_once(8).await.unwrap(), 0);
    assert_eq!(
        effects().await,
        [
            (*follower_original, "tenant-a".into(), "follower".into()),
            head_effect,
            neighbor_effect,
        ]
    );
    let completed = sqlx::query_as::<_, (String, i32, bool)>(
        "SELECT status, attempts, completed_at IS NOT NULL FROM raddle_jobs
         WHERE id = $1 AND message_id = $2",
    )
    .bind(*follower_job)
    .bind(*follower_original)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(completed, ("completed".to_owned(), 1, true));
    assert_eq!(rows().await, after);
    drop(reopened);
    timeout(Duration::from_secs(8), fixture.stream_closed.notified())
        .await
        .unwrap();
    drop(subscriber);
    stop.send(()).unwrap();
    timeout(Duration::from_secs(8), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    pool.close().await;
    println!(
        "unconfirmed ACK deferred follower custody and effect; redelivered head {head_original} reused job {head_job}; typed follower {follower_original} completed job {follower_job}"
    );
}

#[tokio::test]
#[ignore = "requires a fresh disposable PostgreSQL database via RADDLE_PUBSUB_TEST_PG_SOCKET"]
async fn inline_terminal_publication_refusal_leaves_the_original_for_redelivery() {
    let (pool, store) = database("inline_failure").await;
    let (fixture, channel, stop, task) = serve(&pool).await;
    let auth: raddle_pubsub::AsciiMetadataValue = "Bearer local-a".parse().unwrap();
    let sender = Publisher::new(channel.clone(), PUBLISH_TOPIC, "tenant-a", auth.clone()).unwrap();
    assert!(matches!(
        NativeDeadLetter::new(PUBLISH_TOPIC, sender.clone()),
        Err(PublishError::Invalid)
    ));
    let target = Publisher::new(channel.clone(), DLQ_TOPIC, "tenant-a", auth.clone()).unwrap();
    let route = NativeDeadLetter::new(PUBLISH_TOPIC, target).unwrap();
    let original = Envelope::encode(&Order {
        name: "original".into(),
    })
    .unwrap()
    .with_header("exception-type".into(), "untrusted-source".into())
    .unwrap();
    let publication = sender
        .publish("tenant-a", &original, Some("active-order"))
        .await
        .unwrap();
    fixture.state.lock().unwrap().terminal = Some(TerminalFixture {
        source_message: publication.message_id.clone(),
        reject: true,
        copies: Vec::new(),
    });
    let subscriber = || {
        Subscriber::<Order>::new(channel.clone(), A, "tenant-a", "orders", store.clone()).unwrap()
    };
    let decided = async |message: &Envelope| {
        assert_eq!(message.id(), original.id());
        InlineDisposition::DeadLetter(Failure {
            exception_type: "LocalBrokenRule".into(),
            message: "terminal test".into(),
            stack: "α".repeat(900),
            failed_at: chrono::DateTime::from_timestamp(1_750_000_000, 0).unwrap(),
            attempts: 4,
        })
    };
    let refused = subscriber()
        .receive_inline_once(Some(&auth), &route, decided)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        refused.outcome,
        InlineOutcome::DeadLetter(Err(PublishError::Rejected(Code::PermissionDenied)))
    ));
    assert_eq!(refused.settlement, Ok(()));
    {
        let mut state = fixture.state.lock().unwrap();
        assert!(state.acknowledged.is_empty());
        assert_eq!(
            state.retry_requested,
            [(A.into(), publication.message_id.clone(), 1)]
        );
        let terminal = state.terminal.as_mut().unwrap();
        assert!(terminal.copies.is_empty());
        terminal.reject = false;
    }

    let mut reopened = subscriber();
    let confirmed = reopened
        .receive_inline_once(Some(&auth), &route, decided)
        .await
        .unwrap()
        .unwrap();
    let InlineOutcome::DeadLetter(Ok(copy)) = confirmed.outcome else {
        panic!("expected confirmed terminal copy");
    };
    assert_eq!(copy.envelope_id, original.id());
    assert_eq!(copy.message_id, "confirmed-terminal");
    assert_eq!(confirmed.settlement, Ok(()));
    {
        let state = fixture.state.lock().unwrap();
        assert_eq!(state.acknowledged, [(A.into(), publication.message_id, 2)]);
        let [message] = state.terminal.as_ref().unwrap().copies.as_slice() else {
            panic!("expected one positively confirmed terminal payload");
        };
        let attributes = &message.attributes;
        assert_eq!(message.data, original.to_vec().unwrap());
        assert_eq!(attributes["tenant-id"], "tenant-a");
        assert_eq!(attributes["exception-type"], "LocalBrokenRule");
        assert_eq!(attributes["exception-message"], "terminal test");
        assert_eq!(attributes["exception-stack"], "α".repeat(512));
        assert_eq!(attributes["failed-at"], "1750000000000");
        assert_eq!(attributes["original-destination"], PUBLISH_TOPIC);
        assert_eq!(attributes["original-subscription"], A);
        assert_eq!(attributes["attempts"], "4");
    }
    let jobs: i64 = sqlx::query_scalar("SELECT count(*) FROM raddle_jobs")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        jobs, 0,
        "the explicit inline path never stages a durable job"
    );
    assert!(
        reopened
            .receive_inline_once(Some(&auth), &route, decided)
            .await
            .unwrap()
            .is_none()
    );
    drop((reopened, channel, sender, route));
    stop.send(()).unwrap();
    timeout(Duration::from_secs(8), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    pool.close().await;
    println!(
        "denied terminal Publish left source for fresh-handle redelivery; repaired route confirmed exact bytes and bounded diagnostics before the only ACK"
    );
}
