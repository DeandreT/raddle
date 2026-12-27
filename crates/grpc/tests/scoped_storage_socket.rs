//! Generated unary calls keep business writes and enrolled work in the pinned store.
#![cfg(feature = "messaging")]
#![allow(clippy::unwrap_used)]

#[path = "../examples/support/telemetry.rs"]
#[allow(dead_code)]
mod telemetry;

use std::sync::Arc;
use std::time::Duration;

use raddle::RuntimeBuilder;
use raddle::wire::{Envelope, WireMessage};
use raddle_grpc::{
    AuthenticationError, GrpcBuilder, GrpcCall, GrpcStream, Principal, Rejection, RpcFailure,
    TypedGrpc,
};
use raddle_host::Host;
use raddle_messaging::effects::{Effect, HandlerOutput};
use raddle_messaging::scoped::{HandleFuture, LocalOnlyFlush, ScopedHandler};
use raddle_messaging::{
    BoxFuture, BusBuilder, LocalQueue, MessageBus, MessageContext, QueueMode, QueueSettings,
    ScopedRegistration,
};
use raddle_postgres::{Scope, Store};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use telemetry::telemetry_client::TelemetryClient;
use telemetry::telemetry_server::{Telemetry, TelemetryServer};
use telemetry::{LookupRequest, ReadRequest, Reading, UploadSummary};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Channel, Server};
use tonic::{Code, Request, Response, Status, Streaming};

const BUDGET: Duration = Duration::from_secs(8);
const BEARER: &str = "scoped-storage-fixture";
const SUBJECT: &str = "fixture-order-writer";
const PERMISSION: &str = "orders.write";

#[derive(Deserialize, Serialize)]
struct PlaceOrder {
    id: String,
    sku: String,
}

impl WireMessage for PlaceOrder {
    const NAME: &'static str = "grpc.storage.place-order";
    const VERSION: u32 = 1;
}

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
struct OrderPlaced(String);

impl WireMessage for OrderPlaced {
    const NAME: &'static str = "grpc.storage.order-placed";
    const VERSION: u32 = 1;
}

#[derive(Debug, thiserror::Error)]
#[error("order fixture failed")]
struct OrderError;

struct OrderHandler;

impl ScopedHandler<PlaceOrder> for OrderHandler {
    type Resources = ();
    type Reply = Reading;
    type Error = OrderError;

    fn create<'a>(
        &'a self,
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), OrderError>> {
        Box::pin(async { Ok(()) })
    }

    fn handle<'a>(
        &'a self,
        order: &'a PlaceOrder,
        _: &'a mut (),
        scope: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> HandleFuture<'a, Reading, (), OrderError> {
        Box::pin(async move {
            sqlx::query("INSERT INTO fixture_orders (tenant, id, sku) VALUES ($1, $2, $3)")
                .bind(context.origin().tenant())
                .bind(&order.id)
                .bind(&order.sku)
                .execute(scope.connection())
                .await
                .map_err(|_| OrderError)?;
            let mut output = HandlerOutput::reply(Reading {
                sensor: order.id.clone(),
                ..Default::default()
            });
            let intent = context
                .returned(&OrderPlaced(order.id.clone()), true)
                .map_err(|_| OrderError)?;
            output
                .effects
                .push(Effect::Outgoing(intent))
                .map_err(|_| OrderError)?;
            Ok(output)
        })
    }
}

struct OrderRpc {
    grpc: TypedGrpc,
    bus: MessageBus,
    orders: ScopedRegistration<PlaceOrder, OrderHandler>,
}

#[tonic::async_trait]
impl Telemetry for OrderRpc {
    type ReadStream = GrpcStream<Reading>;
    type ExchangeStream = GrpcStream<Reading>;

    async fn lookup(&self, request: Request<LookupRequest>) -> Result<Response<Reading>, Status> {
        self.grpc
            .scoped_unary(request, &self.bus, &self.orders, |body| {
                let (id, sku) = body
                    .sensor
                    .split_once(':')
                    .filter(|(id, sku)| !id.is_empty() && !sku.is_empty())
                    .ok_or_else(|| {
                        Rejection::new(Code::InvalidArgument, "order and SKU required")
                    })?;
                Ok(PlaceOrder {
                    id: id.into(),
                    sku: sku.into(),
                })
            })
            .await
    }

    async fn read(&self, _: Request<ReadRequest>) -> Result<Response<Self::ReadStream>, Status> {
        Err(Status::unimplemented("unused contract"))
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

struct Listener {
    client: TelemetryClient<Channel>,
    stop: oneshot::Sender<()>,
    task: JoinHandle<Result<(), tonic::transport::Error>>,
}

impl Listener {
    async fn start(host: &mut Host, tenant: &'static str, store: Store) -> Self {
        let (queue, runner) = LocalQueue::new(QueueSettings {
            mode: QueueMode::Buffered,
            capacity: 4,
            parallelism: 1,
        })
        .unwrap();
        runner.attach(host, tenant).unwrap();
        let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
        bus.local("orders", queue.clone()).unwrap();
        bus.execution_queue(queue).unwrap();
        bus.durable("order-events", store.clone()).unwrap();
        bus.route::<OrderPlaced>("order-events").unwrap();
        let orders = bus
            .scoped(
                "orders",
                Arc::new(OrderHandler),
                store,
                Arc::new(LocalOnlyFlush),
            )
            .unwrap();
        let grpc = GrpcBuilder::new(
            RuntimeBuilder::default().build(),
            move |bearer: String| async move {
                if bearer != BEARER {
                    return Err(AuthenticationError::Rejected);
                }
                Ok(Principal::new(tenant, SUBJECT, &[PERMISSION]).unwrap())
            },
        )
        .build()
        .typed();
        let service = grpc
            .service(
                TelemetryServer::new(OrderRpc {
                    grpc: grpc.clone(),
                    bus: bus.build(),
                    orders,
                })
                .max_decoding_message_size(raddle_grpc::MAX_MESSAGE_BYTES)
                .max_encoding_message_size(raddle_grpc::MAX_MESSAGE_BYTES),
                &[("Lookup", PERMISSION)],
            )
            .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(async move {
            Server::builder()
                .add_service(service)
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                    let _ = stopped.await;
                })
                .await
        });
        let client = TelemetryClient::connect(format!("http://{address}"))
            .await
            .unwrap();
        Self { client, stop, task }
    }

    async fn order(
        &self,
        order: &str,
        other_store: &'static str,
        other_tenant: &'static str,
    ) -> Result<Reading, RpcFailure> {
        let mut call = GrpcCall::new(BEARER, BUDGET).unwrap();
        let mut request = call.request(LookupRequest {
            sensor: order.into(),
        });
        request
            .metadata_mut()
            .insert("x-store", other_store.parse().unwrap());
        request
            .metadata_mut()
            .insert("tenant-id", other_tenant.parse().unwrap());
        let mut client = self.client.clone();
        let response = call.finish(client.lookup(request)).await?;
        assert!(response.metadata().get("raddle-post-commit").is_none());
        Ok(response.into_inner())
    }

    async fn close(self) {
        self.stop.send(()).unwrap();
        timeout(BUDGET, self.task).await.unwrap().unwrap().unwrap();
    }
}

async fn connect(socket: &str, database: &str, tenant: &str, sku: &str) -> (PgPool, Store) {
    let pool = PgPoolOptions::new()
        .max_connections(3)
        .connect_with(
            PgConnectOptions::new()
                .socket(socket)
                .username(&std::env::var("USER").unwrap())
                .database(database),
        )
        .await
        .unwrap();
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    sqlx::raw_sql(
        "CREATE TABLE fixture_catalog (tenant text, sku text, PRIMARY KEY (tenant, sku));
         CREATE TABLE fixture_orders (
             tenant text, id text, sku text NOT NULL, PRIMARY KEY (tenant, id),
             FOREIGN KEY (tenant, sku) REFERENCES fixture_catalog DEFERRABLE INITIALLY DEFERRED
         );",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("INSERT INTO fixture_catalog (tenant, sku) VALUES ($1, $2)")
        .bind(tenant)
        .bind(sku)
        .execute(&pool)
        .await
        .unwrap();
    (pool, store)
}

async fn assert_committed(pool: &PgPool, tenant: &str, expected: &[(&str, &str)]) {
    let orders: Vec<(String, String, String)> =
        sqlx::query_as("SELECT tenant, id, sku FROM fixture_orders ORDER BY id")
            .fetch_all(pool)
            .await
            .unwrap();
    assert_eq!(orders.len(), expected.len());
    for ((actual_tenant, id, sku), (expected_id, expected_sku)) in orders.iter().zip(expected) {
        assert_eq!(
            (actual_tenant.as_str(), id.as_str(), sku.as_str()),
            (tenant, *expected_id, *expected_sku)
        );
    }
    let jobs = sqlx::query_as::<_, (String, String, String, String, String, Vec<u8>)>(
        "SELECT source, tenant, destination, kind, status, envelope FROM raddle_jobs ORDER BY sequence",
    )
    .fetch_all(pool)
    .await
    .unwrap();
    assert_eq!(jobs.len(), expected.len());
    for ((source, actual_tenant, destination, kind, status, bytes), (id, _)) in
        jobs.iter().zip(expected)
    {
        assert_eq!(source, SUBJECT);
        assert_eq!(actual_tenant, tenant);
        assert_eq!(destination, "order-events");
        assert_eq!(kind, "local");
        assert_eq!(status, "ready");
        let envelope = Envelope::from_slice(bytes, Default::default()).unwrap();
        assert_eq!(
            envelope.decode::<OrderPlaced>().unwrap(),
            OrderPlaced((*id).into())
        );
        assert!(envelope.causation_id().is_some());
    }
}

#[tokio::test]
#[ignore = "requires private PostgreSQL databases rpc17_a and rpc17_b via RADDLE_GRPC_TEST_STORAGE_SOCKET"]
async fn scoped_registrations_isolate_store_tenant_and_outbox_on_commit_and_rollback() {
    let socket = std::env::var("RADDLE_GRPC_TEST_STORAGE_SOCKET").unwrap();
    let (pool_a, store_a) = connect(&socket, "rpc17_a", "tenant-a", "local").await;
    let (pool_b, store_b) = connect(&socket, "rpc17_b", "tenant-b", "neighbor").await;
    let mut host = Host::new(BUDGET).unwrap();
    let a = Listener::start(&mut host, "tenant-a", store_a).await;
    let b = Listener::start(&mut host, "tenant-b", store_b).await;
    let stop_host = host.handle();
    let host_task = tokio::spawn(host.run());

    let initial = [("first", "local")];
    assert_eq!(
        a.order("first:local", "rpc17_b", "tenant-b")
            .await
            .unwrap()
            .sensor,
        "first"
    );
    assert_committed(&pool_a, "tenant-a", &initial).await;
    assert_committed(&pool_b, "tenant-b", &[]).await;

    let stage_count = || async {
        sqlx::query_scalar::<_, i64>("SELECT last_value FROM raddle_jobs_sequence_seq")
            .fetch_one(&pool_a)
            .await
            .unwrap()
    };
    let before = stage_count().await;
    // The same SKU is missing under A's tenant and allowed under B's. The
    // deferred FK fails at A's commit, after the business insert and job staging.
    let (failed, healthy) = tokio::join!(
        a.order("retry:neighbor", "rpc17_b", "tenant-b"),
        b.order("retry:neighbor", "rpc17_a", "tenant-a"),
    );
    assert_eq!(failed.unwrap_err().status().code(), Code::Unknown);
    assert_eq!(healthy.unwrap().sensor, "retry");
    // With no other job writers, the sequence increment witnesses A's attempted
    // outbox insertion even though PostgreSQL rolled back the row itself.
    assert_eq!(stage_count().await, before + 1);
    assert_committed(&pool_a, "tenant-a", &initial).await;
    assert_committed(&pool_b, "tenant-b", &[("retry", "neighbor")]).await;

    assert_eq!(
        a.order("retry:local", "rpc17_b", "tenant-b")
            .await
            .unwrap()
            .sensor,
        "retry"
    );
    assert_committed(
        &pool_a,
        "tenant-a",
        &[("first", "local"), ("retry", "local")],
    )
    .await;
    assert_committed(&pool_b, "tenant-b", &[("retry", "neighbor")]).await;

    a.close().await;
    b.close().await;
    stop_host.shutdown();
    timeout(BUDGET, host_task).await.unwrap().unwrap().unwrap();
    pool_a.close().await;
    pool_b.close().await;
}
