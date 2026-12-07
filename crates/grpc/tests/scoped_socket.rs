//! Real unary gRPC calls into enrolled PostgreSQL saga and outbox execution.
#![cfg(feature = "messaging")]
#![allow(clippy::unwrap_used)]

#[path = "../examples/support/telemetry.rs"]
#[allow(dead_code)]
mod telemetry;

#[path = "scoped_socket/saga_response_only.rs"]
mod saga_response_only;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use raddle::RuntimeBuilder;
use raddle::wire::{Envelope, WireMessage};
use raddle_grpc::peer::{BusPeerConsumer, Delivery, PeerBuilder, PeerClient, PeerEndpoint};
use raddle_grpc::{
    AuthenticationError, GrpcBuilder, GrpcCall, LogicalRpcStore, Principal, Rejection, TypedGrpc,
};
use raddle_host::Host;
use raddle_messaging::effects::{Effect, HandlerOutput};
use raddle_messaging::scoped::{LocalOnlyFlush, ScopedHandler};
use raddle_messaging::{
    BoxFuture, BusBuilder, LocalQueue, MessageBus, MessageContext, QueueMode, QueueSettings,
    ScopedRegistration,
};
use raddle_postgres::{SagaState, Scope, Store};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use telemetry::{LookupRequest, ReadRequest, Reading, UploadSummary, telemetry_server};
use tokio::net::TcpListener;
use tokio::sync::{Notify, oneshot};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use tonic::{Code, Request, Response, Status, Streaming};

const BUDGET: Duration = Duration::from_secs(8);

#[derive(Serialize, Deserialize)]
struct Change {
    id: String,
    action: String,
}

impl WireMessage for Change {
    const NAME: &'static str = "grpc.saga-change";
    const VERSION: u32 = 1;
}

#[derive(Serialize, Deserialize)]
struct Notice(u32);

impl WireMessage for Notice {
    const NAME: &'static str = "grpc.saga-notice";
    const VERSION: u32 = 1;
}

#[derive(Deserialize, Serialize, Default)]
struct State {
    count: u32,
}

impl SagaState for State {
    const NAME: &'static str = "grpc.enrolled-saga";
    const VERSION: u32 = 1;
}

#[derive(Debug, thiserror::Error)]
#[error("private storage or domain diagnostic")]
struct Business;

struct SagaHandler {
    parked: Arc<Notify>,
}

impl ScopedHandler<Change> for SagaHandler {
    type Resources = i32;
    type Reply = Reading;
    type Error = Business;

    fn create<'a>(
        &'a self,
        scope: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> BoxFuture<'a, Result<i32, Business>> {
        Box::pin(async move {
            assert_eq!(context.origin().tenant(), "tenant-a");
            assert_eq!(context.origin().source(), "grpc-saga-caller");
            assert_eq!(context.correlation_id(), uuid::Uuid::from_u128(24));
            assert_eq!(context.envelope().causation_id(), None);
            sqlx::query_scalar("SELECT pg_backend_pid()")
                .fetch_one(scope.connection())
                .await
                .map_err(|_| Business)
        })
    }

    fn handle<'a>(
        &'a self,
        message: &'a Change,
        backend: &'a mut i32,
        scope: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> BoxFuture<'a, Result<HandlerOutput<Reading, i32>, Business>> {
        Box::pin(async move {
            let active: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
                .fetch_one(scope.connection())
                .await
                .map_err(|_| Business)?;
            assert_eq!(*backend, active);
            let tenant = context.origin().tenant();
            let mut saga = scope
                .saga(tenant, &message.id, State::default)
                .await
                .map_err(|_| Business)?;
            if saga.is_completed() {
                return Ok(HandlerOutput::reply(Reading {
                    sensor: message.id.clone(),
                    sequence: saga.state().count,
                    sample: Vec::new(),
                }));
            }
            saga.state_mut().count += 1;
            let count = saga.state().count;
            if message.action == "finish" {
                saga.finish();
            }
            scope.save_saga(&mut saga).await.map_err(|_| Business)?;
            let mut output = HandlerOutput::reply(Reading {
                sensor: message.id.clone(),
                sequence: count,
                sample: Vec::new(),
            });
            output
                .effects
                .push(Effect::Outgoing(
                    context
                        .returned(&Notice(count), true)
                        .map_err(|_| Business)?,
                ))
                .map_err(|_| Business)?;
            if message.action == "fail" {
                return Err(Business);
            }
            if message.action == "park" {
                self.parked.notify_one();
                std::future::pending::<()>().await;
            }
            Ok(output)
        })
    }
}

struct SagaRpc<H: ScopedHandler<Change>> {
    grpc: TypedGrpc,
    bus: MessageBus,
    registration: ScopedRegistration<Change, H>,
    keyed_mappings: Arc<AtomicUsize>,
}

fn decode_change(sensor: String) -> Result<Change, Rejection> {
    let (id, action) = sensor
        .split_once(':')
        .filter(|(id, _)| !id.is_empty())
        .ok_or_else(|| {
            Rejection::new(
                Code::InvalidArgument,
                "saga identity is required in the request body",
            )
        })?;
    Ok(Change {
        id: id.into(),
        action: action.into(),
    })
}

#[tonic::async_trait]
impl<H: ScopedHandler<Change, Reply = Reading>> telemetry_server::Telemetry for SagaRpc<H> {
    type ReadStream = raddle_grpc::GrpcStream<Reading>;
    type ExchangeStream = raddle_grpc::GrpcStream<Reading>;

    async fn lookup(&self, request: Request<LookupRequest>) -> Result<Response<Reading>, Status> {
        self.grpc
            .scoped_unary(request, &self.bus, &self.registration, |body| {
                decode_change(body.sensor)
            })
            .await
    }

    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> Result<Response<Self::ReadStream>, Status> {
        let reply = self
            .grpc
            .scoped_unary(request, &self.bus, &self.registration, |body| {
                self.keyed_mappings.fetch_add(1, Ordering::Relaxed);
                decode_change(body.sensor)
            })
            .await?
            .into_inner();
        Ok(Response::new(Box::pin(futures_util::stream::iter([Ok(
            reply,
        )]))))
    }

    async fn upload(
        &self,
        _: Request<Streaming<Reading>>,
    ) -> Result<Response<UploadSummary>, Status> {
        Err(Status::unimplemented("unused contract"))
    }

    async fn exchange(
        &self,
        _: Request<Streaming<ReadRequest>>,
    ) -> Result<Response<Self::ExchangeStream>, Status> {
        Err(Status::unimplemented("unused contract"))
    }
}

type Client = telemetry::telemetry_client::TelemetryClient<tonic::transport::Channel>;

async fn change(mut client: Client, body: &str) -> Result<Reading, raddle_grpc::RpcFailure> {
    let diagnostic_context = MessageContext::new(
        raddle_messaging::TrustedOrigin::authenticated("different", "untrusted", None).unwrap(),
        Envelope::encode(&Notice(0))
            .unwrap()
            .correlated(uuid::Uuid::from_u128(42), uuid::Uuid::from_u128(43))
            .unwrap(),
        chrono::Utc::now(),
    );
    let mut call = GrpcCall::new("local-saga-fixture", BUDGET)
        .unwrap()
        .with_message_context(&diagnostic_context);
    let mut request = Request::new(LookupRequest {
        sensor: body.into(),
    });
    request.metadata_mut().insert(
        "correlation-id",
        uuid::Uuid::from_u128(24).to_string().parse().unwrap(),
    );
    let mut request = call.request(request);
    request
        .metadata_mut()
        .insert("tenant-id", "untrusted-other-tenant".parse().unwrap());
    request
        .metadata_mut()
        .insert("saga-id", "untrusted-header-id".parse().unwrap());
    call.finish(client.lookup(request))
        .await
        .map(Response::into_inner)
}

async fn state(pool: &PgPool, id: &str) -> (i32, bool) {
    sqlx::query_as("SELECT (state->>'count')::integer, completed FROM raddle_sagas WHERE tenant = 'tenant-a' AND kind = $1 AND correlation = $2")
        .bind(State::NAME).bind(id).fetch_one(pool).await.unwrap()
}

#[tokio::test]
#[ignore = "requires RADDLE_GRPC_TEST_PG_SOCKET for a disposable local PostgreSQL cluster"]
async fn saga_identity_commit_effects_rollback_and_abandoned_rpc_are_scoped() {
    let socket = std::env::var("RADDLE_GRPC_TEST_PG_SOCKET").unwrap();
    let pool = PgPoolOptions::new()
        .max_connections(4)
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
    let logical = LogicalRpcStore::new(pool.clone());
    logical.migrate().await.unwrap();
    sqlx::raw_sql(
        "CREATE FUNCTION fixture_grpc_hold_commit() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             PERFORM pg_advisory_xact_lock(382, 63);
             RETURN NEW;
         END;
         $$;
         CREATE CONSTRAINT TRIGGER fixture_grpc_hold_commit AFTER INSERT ON raddle_sagas
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.correlation = 'held-commit')
         EXECUTE FUNCTION fixture_grpc_hold_commit();",
    )
    .execute(&pool)
    .await
    .unwrap();
    let parked = Arc::new(Notify::new());
    let (queue, runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Buffered,
        capacity: 8,
        parallelism: 2,
    })
    .unwrap();
    let mut host = Host::new(BUDGET).unwrap();
    runner.attach(&mut host, "grpc-saga").unwrap();
    let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
    bus.local("saga", queue.clone()).unwrap();
    bus.execution_queue(queue).unwrap();
    bus.durable("notice", store.clone()).unwrap();
    bus.route::<Notice>("notice").unwrap();
    let registration = bus
        .scoped(
            "saga",
            Arc::new(SagaHandler {
                parked: Arc::clone(&parked),
            }),
            store,
            Arc::new(LocalOnlyFlush),
        )
        .unwrap();
    let stop_host = host.handle();
    let host_task = tokio::spawn(host.run());
    let grpc = GrpcBuilder::new(
        RuntimeBuilder::default().build(),
        |bearer: String| async move {
            if bearer != "local-saga-fixture" {
                return Err(AuthenticationError::Rejected);
            }
            Ok(
                Principal::new("tenant-a", "grpc-saga-caller", &["saga.write", "peer.test"])
                    .unwrap(),
            )
        },
    )
    .build()
    .typed();
    let bus = bus.build();
    let peer = PeerBuilder::new(grpc.clone(), BusPeerConsumer::new(bus.clone()))
        .build("peer.test", "peer.test", "peer.test")
        .unwrap();
    let keyed_mappings = Arc::new(AtomicUsize::new(0));
    let mut service = grpc
        .service(
            telemetry_server::TelemetryServer::new(SagaRpc {
                grpc: grpc.clone(),
                bus,
                registration,
                keyed_mappings: Arc::clone(&keyed_mappings),
            })
            .max_decoding_message_size(raddle_grpc::MAX_MESSAGE_BYTES)
            .max_encoding_message_size(raddle_grpc::MAX_MESSAGE_BYTES),
            &[("Lookup", "saga.write"), ("Read", "saga.write")],
        )
        .unwrap();
    service
        .require_idempotency("Read", "idempotency-key", Duration::from_millis(1), logical)
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel();
    let server = tokio::spawn(async move {
        Server::builder()
            .add_service(service)
            .add_service(peer)
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                let _ = stopped.await;
            })
            .await
    });
    let client = Client::connect(format!("http://{address}")).await.unwrap();
    let status = change(client.clone(), "").await.unwrap_err();
    assert_eq!(status.status().code(), Code::InvalidArgument);
    assert_eq!(
        change(client.clone(), "order:add").await.unwrap().sequence,
        1
    );
    assert_eq!(state(&pool, "order").await, (1, false));
    let status = change(client.clone(), "order:fail").await.unwrap_err();
    assert_eq!(status.status().code(), Code::FailedPrecondition);
    assert_eq!(status.status().message(), "request rejected");
    assert_eq!(state(&pool, "order").await, (1, false));
    assert_eq!(
        change(client.clone(), "order:finish")
            .await
            .unwrap()
            .sequence,
        2
    );
    assert_eq!(state(&pool, "order").await, (2, true));
    assert_eq!(
        change(client.clone(), "order:add").await.unwrap().sequence,
        2
    );

    let cancelled = tokio::spawn(change(client.clone(), "cancelled:park"));
    tokio::time::timeout(BUDGET, parked.notified())
        .await
        .unwrap();
    let cancelled_at = tokio::time::Instant::now();
    cancelled.abort();
    assert!(cancelled.await.unwrap_err().is_cancelled());
    assert_eq!(
        change(client.clone(), "cancelled:add")
            .await
            .unwrap()
            .sequence,
        1
    );
    assert!(cancelled_at.elapsed() < BUDGET - Duration::from_millis(250));
    assert_eq!(state(&pool, "cancelled").await, (1, false));

    let jobs: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM raddle_jobs WHERE tenant = 'tenant-a' AND destination = 'notice'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(jobs, 3);
    let forged: i64 = sqlx::query_scalar("SELECT count(*) FROM raddle_sagas WHERE tenant <> 'tenant-a' OR correlation = 'untrusted-header-id'")
        .fetch_one(&pool).await.unwrap();
    assert_eq!(forged, 0);

    // Hold the ordinary unkeyed host transaction at COMMIT, then drop its RPC.
    let mut gate = pool.acquire().await.unwrap();
    sqlx::query("SELECT pg_advisory_lock(382, 63)")
        .execute(&mut *gate)
        .await
        .unwrap();
    let pending = tokio::spawn(change(client.clone(), "held-commit:add"));
    tokio::time::timeout(BUDGET, async {
        loop {
            let committing: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT FROM pg_locks AS locks JOIN pg_stat_activity AS activity
                 USING (pid) WHERE locks.locktype = 'advisory' AND locks.classid = 382
                 AND locks.objid = 63 AND NOT locks.granted AND activity.query = 'COMMIT')",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            if committing {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    pending.abort();
    assert!(pending.await.unwrap_err().is_cancelled());
    let call = |mut client: Client| async move {
        let mut call = GrpcCall::new("local-saga-fixture", BUDGET).unwrap();
        let mut request = call.request(ReadRequest {
            sensor: "held-commit:add".into(),
            limit: 1,
        });
        request
            .metadata_mut()
            .insert("idempotency-key", "same".parse().unwrap());
        client.read(request).await.unwrap_err()
    };
    let (first, concurrent) = tokio::join!(call(client.clone()), call(client.clone()));
    // The duplicate may see the first admission's fenced claim before release.
    let codes = [first.code(), concurrent.code()];
    assert!(codes.contains(&Code::FailedPrecondition));
    assert!(
        codes
            .iter()
            .all(|code| matches!(code, Code::FailedPrecondition | Code::AlreadyExists))
    );
    assert_eq!(call(client.clone()).await.code(), Code::FailedPrecondition);
    assert_eq!(keyed_mappings.load(Ordering::Relaxed), 0);
    let visible: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT FROM raddle_sagas WHERE correlation = 'held-commit')",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(!visible);
    sqlx::query("SELECT pg_advisory_unlock(382, 63)")
        .execute(&mut *gate)
        .await
        .unwrap();
    drop(gate);

    let channel = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let peer = PeerClient::new(
        [(
            "local-peer".to_owned(),
            PeerEndpoint::new(channel, "local-saga-fixture", "tenant-a").unwrap(),
        )],
        BUDGET,
    )
    .unwrap();
    let notice = Envelope::encode(&Notice(9)).unwrap();
    assert_eq!(
        peer.send("local-peer", &notice).await.unwrap(),
        Delivery::Accepted
    );
    assert_eq!(
        peer.send("local-peer", &notice).await.unwrap(),
        Delivery::Accepted
    );
    let conflicting = notice.rebody(&Notice(10), Default::default()).unwrap();
    assert_eq!(
        peer.send("local-peer", &conflicting).await.unwrap(),
        Delivery::Rejected
    );
    let copies: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM raddle_jobs WHERE tenant = 'tenant-a' AND message_id = $1",
    )
    .bind(notice.id())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(copies, 1);

    drop(client);
    stop.send(()).unwrap();
    tokio::time::timeout(BUDGET, server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    stop_host.shutdown();
    tokio::time::timeout(BUDGET, host_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(state(&pool, "held-commit").await, (1, false));
    pool.close().await;
}
