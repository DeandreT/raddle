//! Ordinary bus and durable publication preserve the trusted tenant over real sockets.
#![cfg(all(feature = "transport-client", feature = "transport-messaging"))]
#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::http::HeaderMap;
use chrono::Utc;
use raddle::RuntimeBuilder;
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, WireMessage};
use raddle_axum::transport::{BatchEndpoint, BatchIngress, BatchQueue, TransportClient};
use raddle_axum::{ApiError, Permission, Principal};
use raddle_host::Host;
use raddle_messaging::effects::{Effect, HandlerOutput};
use raddle_messaging::scoped::{ConfirmedFlush, ScopedHandler};
use raddle_messaging::{
    BoxFuture, BusBuilder, BusError, LocalQueue, MessageContext, QueueMode, QueueSettings,
    TrustedOrigin,
};
use raddle_postgres::{Delivery, DeliveryKind, JobStatus, OutboxWorker, RetryPolicy, Scope, Store};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

const WAIT: Duration = Duration::from_secs(15);

#[derive(Serialize, Deserialize)]
struct Command(u32);
impl WireMessage for Command {
    const NAME: &'static str = "fixture.scoped-http-command";
    const VERSION: u32 = 1;
}

#[derive(Serialize, Deserialize)]
struct Root;
impl WireMessage for Root {
    const NAME: &'static str = "fixture.scoped-http-root";
    const VERSION: u32 = 1;
}

#[derive(Debug, thiserror::Error)]
#[error("fixture scoped handler failure")]
struct Failure;

struct Emit;
impl ScopedHandler<Root> for Emit {
    type Resources = ();
    type Reply = ();
    type Error = Failure;

    fn create<'a>(
        &'a self,
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), Failure>> {
        Box::pin(async { Ok(()) })
    }

    fn handle<'a>(
        &'a self,
        _: &'a Root,
        _: &'a mut (),
        _: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> BoxFuture<'a, Result<HandlerOutput<(), ()>, Failure>> {
        Box::pin(async move {
            let mut result = HandlerOutput::reply(());
            let outgoing = context.returned(&Command(7), true).map_err(|_| Failure)?;
            result
                .effects
                .push(Effect::Outgoing(outgoing))
                .map_err(|_| Failure)?;
            Ok(result)
        })
    }
}

#[derive(Default)]
struct TcpCustody(AtomicUsize);

impl raddle_tcp::Consumer for TcpCustody {
    async fn accept(&self, _: raddle_tcp::Peer, envelope: Envelope) -> raddle_tcp::Delivery {
        if envelope.decode::<Command>().is_err() {
            return raddle_tcp::Delivery::Rejected;
        }
        self.0.fetch_add(1, Ordering::SeqCst);
        raddle_tcp::Delivery::Accepted
    }
}

fn origin(tenant: &str) -> TrustedOrigin {
    TrustedOrigin::authenticated(tenant, "verified-sender", None).unwrap()
}

fn misleading(value: u32) -> Envelope {
    Envelope::encode(&Command(value))
        .unwrap()
        .with_header("tenant".into(), "tenant-a".into())
        .unwrap()
}

fn policy() -> RetryPolicy {
    RetryPolicy::try_new(Duration::from_millis(1), Duration::from_secs(1), WAIT).unwrap()
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable DATABASE_URL and RADDLE_HTTP_TENANT_FIXTURE_DIR"]
async fn bus_preflights_all_routes_and_outboxes_publish_the_persisted_tenant(pool: PgPool) {
    let options = pool.connect_options().as_ref().clone();
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let checked = calls.clone();
    let mut ingress = BatchIngress::new(move |headers: &HeaderMap| {
        checked.fetch_add(1, Ordering::SeqCst);
        let (tenant, subject) = match headers
            .get("authorization")
            .and_then(|value| value.to_str().ok())
        {
            Some("Bearer fixture-a") => ("tenant-a", "receiver-a"),
            Some("Bearer fixture-b") => ("tenant-b", "receiver-b"),
            _ => return Err(ApiError::unauthorized()),
        };
        Principal::try_new(tenant, subject, [Permission::Invoke])
    });
    let mut orders = BatchQueue::new(store.clone(), |_| true);
    orders.allow::<Command>().unwrap();
    ingress.queue("orders", orders).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (stop_http, stopped) = oneshot::channel();
    let app = ingress.build().unwrap();
    let http_task = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            })
            .await
    });
    let http = TransportClient::new(
        [
            (
                "http-a".into(),
                BatchEndpoint::new(&base, "orders", "fixture-a", "tenant-a").unwrap(),
            ),
            (
                "http-b".into(),
                BatchEndpoint::new(&base, "orders", "fixture-b", "tenant-b").unwrap(),
            ),
            (
                "missing".into(),
                BatchEndpoint::new(&base, "missing", "fixture-a", "tenant-a").unwrap(),
            ),
        ],
        WAIT,
    )
    .unwrap();

    let tcp_limits = raddle_tcp::Limits::default();
    let listener = raddle_tcp::Receiver::bind("127.0.0.1:0".parse().unwrap(), tcp_limits)
        .await
        .unwrap();
    let tcp_port = listener.local_addr().unwrap().port();
    let tcp_state = Arc::new(TcpCustody::default());
    let cancel_tcp = CancellationToken::new();
    let tcp_task = tokio::spawn(listener.run(Arc::clone(&tcp_state), cancel_tcp.clone()));
    let tcp = || {
        raddle_tcp::Publisher::try_new(
            BTreeMap::from([(
                "tcp".into(),
                raddle_tcp::Endpoint::try_new("127.0.0.1", tcp_port).unwrap(),
            )]),
            tcp_limits,
        )
        .unwrap()
    };

    let jobs = || {
        sqlx::query_as::<_, (String, i32)>(
            "SELECT tenant,(convert_from(envelope,'UTF8')::jsonb->>'payload')::integer
         FROM raddle_jobs WHERE destination='orders' ORDER BY 2",
        )
        .fetch_all(&pool)
    };
    let count_siblings = || {
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM raddle_jobs WHERE destination='local-copy'",
        )
        .fetch_one(&pool)
    };
    let mut requests = BusBuilder::new(RuntimeBuilder::default().build());
    requests.remote("http-a", http.clone()).unwrap();
    requests.route::<Command>("http-a").unwrap();
    assert!(matches!(
        requests
            .build()
            .send_requiring_response::<Command, Command>(&Command(1), "reply")
            .await,
        Err(BusError::Transport(TransportError::Rejected))
    ));
    let mut routes = BusBuilder::new(RuntimeBuilder::default().build());
    routes.durable("local-copy", store.clone()).unwrap();
    routes.remote("tcp", tcp()).unwrap();
    routes.remote("http-a", http.clone()).unwrap();
    routes.remote("http-b", http.clone()).unwrap();
    routes.route::<Command>("local-copy").unwrap();
    routes.route::<Command>("tcp").unwrap();
    routes.route::<Command>("http-a").unwrap();
    let bus = routes.build();
    assert!(matches!(
        http.publish("http-a", &misleading(1)).await,
        Err(TransportError::Rejected)
    ));
    assert!(matches!(
        bus.dispatch(
            MessageContext::new(origin("tenant-b"), misleading(1), Utc::now()),
            true
        )
        .await,
        Err(BusError::Transport(TransportError::Rejected))
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(tcp_state.0.load(Ordering::SeqCst), 0);
    assert_eq!(count_siblings().await.unwrap(), 0);
    bus.send(&Command(2), origin("tenant-a")).await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(tcp_state.0.load(Ordering::SeqCst), 1);
    assert_eq!(count_siblings().await.unwrap(), 1);
    bus.send_to("http-b", &Command(3), origin("tenant-b"))
        .await
        .unwrap();
    assert_eq!(
        jobs().await.unwrap(),
        [("tenant-a".into(), 2), ("tenant-b".into(), 3)]
    );

    // Legitimate endpoint refusal leaves the independent neutral sibling confirmed.
    let mut partial = BusBuilder::new(RuntimeBuilder::default().build());
    partial.remote("missing", http.clone()).unwrap();
    partial.remote("tcp", tcp()).unwrap();
    partial.route::<Command>("missing").unwrap();
    partial.route::<Command>("tcp").unwrap();
    assert!(matches!(
        partial.build().send(&Command(4), origin("tenant-a")).await,
        Err(BusError::Transport(TransportError::Rejected))
    ));
    assert_eq!(tcp_state.0.load(Ordering::SeqCst), 2);

    let mut scope = store.begin().await.unwrap();
    let bad_pg = scope
        .stage(
            "old-sender",
            "tenant-b",
            &misleading(50),
            &[Delivery::new(DeliveryKind::Remote, "http-a", Utc::now())],
        )
        .await
        .unwrap()[0];
    let good_pg = scope
        .stage(
            "old-sender",
            "tenant-b",
            &misleading(5),
            &[Delivery::new(DeliveryKind::Remote, "http-b", Utc::now())],
        )
        .await
        .unwrap()[0];
    scope.commit(Utc::now()).await.unwrap();
    let restarted_pool = PgPoolOptions::new()
        .max_connections(4)
        .connect_with(options)
        .await
        .unwrap();
    let restarted = Store::new(restarted_pool.clone());
    let worker = OutboxWorker::new(restarted.clone(), http.clone(), policy());
    let before = calls.load(Ordering::SeqCst);
    assert_eq!(worker.run_once(10).await.unwrap(), 2);
    assert_eq!(calls.load(Ordering::SeqCst), before + 1);
    assert_eq!(
        restarted
            .inspect("tenant-b", bad_pg)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Dead
    );
    assert_eq!(
        restarted
            .inspect("tenant-b", good_pg)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Completed
    );

    let files =
        tempfile::tempdir_in(std::env::var_os("RADDLE_HTTP_TENANT_FIXTURE_DIR").unwrap()).unwrap();
    let path = files.path().join("outbox.sqlite");
    let sqlite = raddle_sqlite::Store::open(&path).await.unwrap();
    sqlite.migrate().await.unwrap();
    let mut scope = sqlite.begin().await.unwrap();
    let bad_sqlite = scope
        .stage(
            "old-sender",
            "tenant-b",
            &misleading(60),
            &[raddle_sqlite::Delivery::new(
                raddle_sqlite::DeliveryKind::Remote,
                "http-a",
                Utc::now(),
            )],
        )
        .await
        .unwrap()[0];
    let good_sqlite = scope
        .stage(
            "old-sender",
            "tenant-b",
            &misleading(6),
            &[raddle_sqlite::Delivery::new(
                raddle_sqlite::DeliveryKind::Remote,
                "http-b",
                Utc::now(),
            )],
        )
        .await
        .unwrap()[0];
    scope.commit(Utc::now()).await.unwrap();
    sqlite.close().await;
    let sqlite = raddle_sqlite::Store::open(&path).await.unwrap();
    let before = calls.load(Ordering::SeqCst);
    let worker = raddle_sqlite::OutboxWorker::try_new(sqlite.clone(), http.clone(), WAIT).unwrap();
    assert!(worker.run_once().await.unwrap());
    assert!(worker.run_once().await.unwrap());
    assert!(!worker.run_once().await.unwrap());
    assert_eq!(calls.load(Ordering::SeqCst), before + 1);
    assert_eq!(
        sqlite
            .inspect("tenant-b", bad_sqlite)
            .await
            .unwrap()
            .unwrap()
            .status,
        "dead"
    );
    assert_eq!(
        sqlite
            .inspect("tenant-b", good_sqlite)
            .await
            .unwrap()
            .unwrap()
            .status,
        "completed"
    );
    sqlite.close().await;

    let (queue, runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Buffered,
        capacity: 4,
        parallelism: 1,
    })
    .unwrap();
    let mut host = Host::new(WAIT).unwrap();
    runner.attach(&mut host, "tenant-test").unwrap();
    let stop_host = host.handle();
    let host_task = tokio::spawn(host.run());
    let mut routes = BusBuilder::new(RuntimeBuilder::default().build());
    routes.local("root", queue.clone()).unwrap();
    routes.execution_queue(queue).unwrap();
    routes.remote("http-b", http.clone()).unwrap();
    routes.route::<Command>("http-b").unwrap();
    let registration = routes
        .scoped(
            "root",
            Arc::new(Emit),
            restarted.clone(),
            Arc::new(ConfirmedFlush::new(restarted, http.clone(), policy())),
        )
        .unwrap();
    let bus = routes.build();
    let context =
        |tenant| MessageContext::new(origin(tenant), Envelope::encode(&Root).unwrap(), Utc::now());
    assert!(
        bus.invoke_scoped(&registration, context("tenant-a"))
            .await
            .is_err()
    );
    assert!(
        bus.invoke_scoped(&registration, context("tenant-b"))
            .await
            .unwrap()
            .post_commit
            .is_ok()
    );
    assert_eq!(
        jobs().await.unwrap(),
        [
            ("tenant-a".into(), 2),
            ("tenant-b".into(), 3),
            ("tenant-b".into(), 5),
            ("tenant-b".into(), 6),
            ("tenant-b".into(), 7)
        ]
    );

    // Direct batch calls still use the chosen application credential, and never
    // promote tenant claims in an original envelope into authorization.
    let direct = misleading(8);
    assert_eq!(
        http.send_batch("http-b", [&direct])
            .await
            .unwrap()
            .members()[0]
            .receipt(),
        raddle_axum::transport::BatchReceipt::Accepted
    );
    assert_eq!(
        jobs().await.unwrap().last().unwrap(),
        &("tenant-b".into(), 8)
    );
    stop_host.shutdown();
    stop_http.send(()).unwrap();
    cancel_tcp.cancel();
    tokio::time::timeout(WAIT, host_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    tokio::time::timeout(WAIT, http_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    tokio::time::timeout(WAIT, tcp_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    restarted_pool.close().await;
    pool.close().await;
}
