//! A lost HTTPS receipt after real ingress commit leaves durable sender custody.
//! Set `SSL_CERT_FILE` to the fixture CA; the server certificate needs a 127.0.0.1 IP SAN.
#![cfg(feature = "transport-client")]
#![allow(clippy::unwrap_used)]

use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::extract::Request;
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::{self, Next};
use axum::serve::Listener;
use axum::{Router, response::Response};
use chrono::{DateTime, Utc};
use raddle::wire::{Envelope, WireMessage};
use raddle_axum::transport::{BatchEndpoint, BatchIngress, BatchQueue, TransportClient};
use raddle_axum::{ApiError, Permission, Principal};
use raddle_postgres::{Delivery, DeliveryKind, JobStatus, OutboxWorker, RetryPolicy, Store};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use tokio_rustls::server::TlsStream;
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(10);
const TENANT: &str = "tenant-a";

#[derive(Deserialize, Serialize)]
struct Order(u32);

impl WireMessage for Order {
    const NAME: &'static str = "fixture.https-order";
    const VERSION: u32 = 1;
}

struct TlsListener(TcpListener, TlsAcceptor);

impl Listener for TlsListener {
    type Io = TlsStream<TcpStream>;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            let (socket, address) = Listener::accept(&mut self.0).await;
            if let Ok(Ok(tls)) = timeout(WAIT, self.1.accept(socket)).await {
                return (tls, address);
            }
        }
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.0.local_addr()
    }
}

async fn serve(
    app: Router,
    directory: &Path,
) -> (String, oneshot::Sender<()>, JoinHandle<io::Result<()>>) {
    let certificate = CertificateDer::from_pem_file(directory.join("server.pem")).unwrap();
    let key = PrivateKeyDer::from_pem_file(directory.join("server-key.pem")).unwrap();
    let config = ServerConfig::builder_with_provider(Arc::new(
        tokio_rustls::rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(vec![certificate], key)
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("https://{}", listener.local_addr().unwrap());
    let (stop, stopped) = oneshot::channel();
    let server = tokio::spawn(async move {
        axum::serve(
            TlsListener(listener, TlsAcceptor::from(Arc::new(config))),
            app,
        )
        .with_graceful_shutdown(async {
            let _ = stopped.await;
        })
        .await
    });
    (origin, stop, server)
}

fn endpoints(origin: &str) -> [(String, BatchEndpoint); 2] {
    [
        (
            "orders".into(),
            BatchEndpoint::new(origin, "orders", "orders", TENANT).unwrap(),
        ),
        (
            "denied".into(),
            BatchEndpoint::new(origin, "orders", "denied", TENANT).unwrap(),
        ),
    ]
}

fn authenticate(headers: &HeaderMap) -> Result<Principal, ApiError> {
    match headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    {
        Some("Bearer orders") => {
            Principal::try_new(TENANT, "verified-sender", [Permission::Invoke])
        }
        Some("Bearer denied") => Principal::try_new(TENANT, "denied", []),
        _ => Err(ApiError::unauthorized()),
    }
}

async fn stage(store: &Store, alias: &str, envelope: &Envelope) -> Uuid {
    let mut scope = store.begin().await.unwrap();
    let job = scope
        .stage(
            "sender",
            TENANT,
            envelope,
            &[Delivery::new(DeliveryKind::Remote, alias, Utc::now())],
        )
        .await
        .unwrap()[0];
    scope.commit(Utc::now()).await.unwrap();
    job
}

#[derive(Debug, PartialEq, sqlx::FromRow)]
struct Custody {
    id: Uuid,
    message_id: Uuid,
    tenant: String,
    source: String,
    envelope: Vec<u8>,
}

async fn custody(pool: &PgPool) -> Vec<Custody> {
    sqlx::query_as("SELECT id, message_id, tenant, source, envelope FROM raddle_jobs")
        .fetch_all(pool)
        .await
        .unwrap()
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable DATABASE_URL, RADDLE_HTTP_TEST_TLS_DIR and SSL_CERT_FILE"]
async fn native_https_lost_batch_receipt_reopens_the_durable_sender_without_duplicate_custody(
    pool: PgPool,
) {
    let sender_options = pool.connect_options().as_ref().clone();
    let receiver_database = format!("https_receiver_{}", Uuid::new_v4().simple());
    sqlx::raw_sql(&format!("CREATE DATABASE {receiver_database}"))
        .execute(&pool)
        .await
        .unwrap();
    let receiver_pool = PgPoolOptions::new()
        .connect_with(sender_options.clone().database(&receiver_database))
        .await
        .unwrap();
    let sender = Store::new(pool.clone());
    let receiver = Store::new(receiver_pool.clone());
    sender.migrate().await.unwrap();
    receiver.migrate().await.unwrap();

    let mut queue = BatchQueue::new(receiver, |principal| {
        principal.subject() == "verified-sender"
    });
    queue.allow::<Order>().unwrap();
    let mut ingress = BatchIngress::new(authenticate);
    ingress.queue("orders", queue).unwrap();
    let app = ingress.build().unwrap();
    let lose_receipt = app.clone().layer(middleware::from_fn(
        |request: Request, next: Next| async move {
            let response = next.run(request).await;
            assert_eq!(response.status(), StatusCode::OK);
            // Ingress has committed. Fail the HTTP body before any receipt is readable.
            let (mut parts, _) = response.into_parts();
            parts.headers.remove(header::CONTENT_LENGTH);
            let lost = futures_util::stream::iter([Err::<Bytes, _>(io::Error::other(
                "fixture lost committed receipt",
            ))]);
            Response::from_parts(parts, Body::from_stream(lost))
        },
    ));
    let directory = PathBuf::from(std::env::var_os("RADDLE_HTTP_TEST_TLS_DIR").unwrap());
    let (origin, stop, server) = serve(lose_receipt, &directory).await;

    let client = |origin| TransportClient::new(endpoints(origin), WAIT).unwrap();
    let order = Envelope::encode(&Order(7))
        .unwrap()
        .with_header("tenant".into(), "untrusted".into())
        .unwrap();
    let retry = Duration::from_secs(2);
    let policy = RetryPolicy::try_new(retry, retry, WAIT).unwrap();
    let job = stage(&sender, "orders", &order).await;
    let worker = OutboxWorker::new(sender.clone(), client(&origin), policy);
    let started = Utc::now();
    assert_eq!(worker.run_once(1).await.unwrap(), 1);
    let pending = sender.inspect(TENANT, job).await.unwrap().unwrap();
    assert_eq!(
        (pending.status, pending.attempts, pending.message_id),
        (JobStatus::Ready, 1, order.id())
    );
    let committed = custody(&receiver_pool).await;
    let [accepted] = committed.as_slice() else {
        panic!("expected exactly one committed receiver delivery");
    };
    assert_eq!(accepted.message_id, order.id());
    assert_eq!(accepted.tenant, TENANT);
    assert_eq!(accepted.source, "verified-sender");
    assert_eq!(accepted.envelope, order.to_vec().unwrap());
    drop(worker);
    drop(sender);
    pool.close().await;
    stop.send(()).unwrap();
    timeout(WAIT, server).await.unwrap().unwrap().unwrap();

    let reopened_pool = PgPoolOptions::new()
        .connect_with(sender_options)
        .await
        .unwrap();
    let reopened = Store::new(reopened_pool.clone());
    let (origin, stop, server) = serve(app, &directory).await;
    let worker = OutboxWorker::new(reopened.clone(), client(&origin), policy);
    let due: DateTime<Utc> =
        sqlx::query_scalar("SELECT available_at FROM raddle_jobs WHERE id = $1")
            .bind(job)
            .fetch_one(&reopened_pool)
            .await
            .unwrap();
    assert!(due >= started + retry);
    timeout(
        WAIT,
        sqlx::query("SELECT pg_sleep_until($1)")
            .bind(due)
            .execute(&reopened_pool),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(worker.run_once(1).await.unwrap(), 1);
    let completed = reopened.inspect(TENANT, job).await.unwrap().unwrap();
    assert_eq!(
        (completed.status, completed.attempts, completed.message_id),
        (JobStatus::Completed, 2, order.id())
    );
    assert_eq!(custody(&receiver_pool).await, committed);

    let refused = Envelope::encode(&Order(9)).unwrap();
    let denied = stage(&reopened, "denied", &refused).await;
    assert_eq!(worker.run_once(1).await.unwrap(), 1);
    let dead = reopened.inspect(TENANT, denied).await.unwrap().unwrap();
    assert_eq!(
        (dead.status, dead.attempts, dead.message_id),
        (JobStatus::Dead, 1, refused.id())
    );
    assert_eq!(worker.run_once(1).await.unwrap(), 0);
    assert_eq!(custody(&receiver_pool).await, committed);

    drop(worker);
    stop.send(()).unwrap();
    timeout(WAIT, server).await.unwrap().unwrap().unwrap();
    receiver_pool.close().await;
    // A closed pool's final backend can still be exiting. This database belongs to this test.
    sqlx::raw_sql(&format!("DROP DATABASE {receiver_database} WITH (FORCE)"))
        .execute(&reopened_pool)
        .await
        .unwrap();
    reopened_pool.close().await;
}
