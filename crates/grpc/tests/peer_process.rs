//! An application peer sends native envelopes to a separate Rust receiver process.
#![cfg(feature = "messaging")]
#![allow(clippy::unwrap_used)]

use std::convert::Infallible;
use std::io;
use std::net::SocketAddr;
use std::process::Stdio;
use std::time::Duration;

use chrono::Utc;
use prost::Message as _;
use raddle::RuntimeBuilder;
use raddle::wire::{Envelope, WireMessage};
use raddle_grpc::peer::protocol::{
    CallRequest, Disposition, EnvelopeFrame, peer_client::PeerClient as RawPeer,
};
use raddle_grpc::peer::{
    BusPeerConsumer, Delivery, PeerBuilder, PeerClient, PeerEndpoint, PeerError,
};
use raddle_grpc::{Authenticated, AuthenticationError, GrpcBuilder, GrpcCall, Principal};
use raddle_messaging::BusBuilder;
use raddle_postgres::{
    Delivery as JobDelivery, DeliveryKind, JobStatus, OutboxWorker, RetryPolicy, Store,
};
use serde::{Deserialize, Serialize};
use sqlx::{ConnectOptions as _, PgPool};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::process::{Child, Command};
use tokio::time::{sleep, timeout};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::Code;
use tonic::transport::{Channel, Endpoint, Server};
use uuid::Uuid;

const INBOX: &str = "invoice-inbox";
const CALL: Duration = Duration::from_secs(12);
const WAIT: Duration = Duration::from_secs(25);
const CHILD_ADDRESS: &str = "RADDLE_PEER_PROCESS_BIND";
const CHILD_DATABASE: &str = "RADDLE_PEER_PROCESS_DATABASE";
const READY: &str = "peer-ready ";

#[derive(Debug, PartialEq, Deserialize, Serialize)]
struct Invoice<const VERSION: u32> {
    number: String,
    total_cents: u32,
    memo: String,
}

impl<const VERSION: u32> WireMessage for Invoice<VERSION> {
    const NAME: &'static str = "process.invoice";
    const VERSION: u32 = VERSION;
}

impl raddle::Request for Invoice<2> {
    type Reply = Quote;
    type Error = Infallible;
}

#[derive(Debug, PartialEq, Deserialize, Serialize)]
struct Quote {
    tenant: String,
    number: String,
    total_cents: u32,
}

impl WireMessage for Quote {
    const NAME: &'static str = "process.invoice-quote";
    const VERSION: u32 = 1;
}

fn invoice<const VERSION: u32>(number: &str) -> Invoice<VERSION> {
    Invoice {
        number: number.to_owned(),
        total_cents: 1950,
        memo: "Réglé ✓ — deposit".to_owned(),
    }
}

fn envelope<const VERSION: u32>(number: &str) -> Envelope {
    Envelope::encode(&invoice::<VERSION>(number))
        .unwrap()
        .correlated(Uuid::new_v4(), Uuid::new_v4())
        .unwrap()
        .with_header("tenant".into(), "untrusted-tenant".into())
        .unwrap()
}

fn authorize(credential: &str) -> Result<Principal, AuthenticationError> {
    let tenant = match credential {
        "fixture-a" => "tenant-a",
        "fixture-b" => "tenant-b",
        _ => return Err(AuthenticationError::Rejected),
    };
    Principal::new(
        tenant,
        "invoice-service",
        &["peer.health", "peer.send", "peer.call"],
    )
    .map_err(|_| AuthenticationError::Unavailable)
}

#[tokio::test]
async fn peer_receiver_process() {
    let Ok(bind) = std::env::var(CHILD_ADDRESS) else {
        return;
    };
    let pool = PgPool::connect(&std::env::var(CHILD_DATABASE).unwrap())
        .await
        .unwrap();
    let store = Store::new(pool.clone());
    let mut runtime = RuntimeBuilder::default();
    runtime
        .handle(|request: Authenticated<Invoice<2>>| async move {
            let (principal, _, invoice) = request.into_parts();
            Ok(Quote {
                tenant: principal.tenant().to_owned(),
                number: invoice.number,
                total_cents: invoice.total_cents,
            })
        })
        .unwrap();
    let runtime = runtime.build();
    let mut inbound = BusBuilder::new(runtime.clone());
    inbound.durable(INBOX, store).unwrap();
    inbound.route::<Invoice<2>>(INBOX).unwrap();
    let grpc = GrpcBuilder::new(runtime, |credential: String| async move {
        authorize(&credential)
    })
    .build();
    let mut peer = PeerBuilder::new(grpc.typed(), BusPeerConsumer::new(inbound.build()));
    peer.request::<Invoice<2>>().unwrap();
    let service = peer.build("peer.health", "peer.send", "peer.call").unwrap();

    let listener = TcpListener::bind(bind).await.unwrap();
    println!("{READY}{}", listener.local_addr().unwrap());
    Server::builder()
        .add_service(service)
        .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
            tokio::task::spawn_blocking(|| {
                let mut command = String::new();
                io::stdin().read_line(&mut command).unwrap();
                assert_eq!(command, "stop\n");
            })
            .await
            .unwrap();
        })
        .await
        .unwrap();
    pool.close().await;
}

struct Receiver {
    process: Child,
    address: SocketAddr,
}

impl Receiver {
    async fn start(pool: &PgPool, bind: SocketAddr) -> Self {
        let mut process = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "peer_receiver_process", "--nocapture"])
            .env(CHILD_ADDRESS, bind.to_string())
            .env(
                CHILD_DATABASE,
                pool.connect_options().to_url_lossy().as_str(),
            )
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let pid = process.id().unwrap();
        assert_ne!(pid, std::process::id());
        let mut output = BufReader::new(process.stdout.take().unwrap());
        let address = timeout(WAIT, async {
            let mut line = String::new();
            while output.read_line(&mut line).await.unwrap() != 0 {
                if let Some(address) = line.strip_prefix(READY) {
                    return address.trim_end().parse::<SocketAddr>().unwrap();
                }
                line.clear();
            }
            panic!("receiver exited before reporting its listener");
        })
        .await
        .unwrap();
        // Keep the child stdout pipe open so libtest can finish when it stops.
        process.stdout = Some(output.into_inner());
        assert!(address.ip().is_loopback());
        println!(
            "sender pid={} receiver pid={pid} listening at {address}",
            std::process::id()
        );
        Self { process, address }
    }

    async fn stop(mut self) {
        let mut command = self.process.stdin.take().unwrap();
        command.write_all(b"stop\n").await.unwrap();
        drop(command);
        let result = timeout(WAIT, self.process.wait_with_output())
            .await
            .unwrap()
            .unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stdout)
        );
    }
}

fn endpoint(channel: &Channel, credential: &str, tenant: &str) -> PeerEndpoint {
    PeerEndpoint::new(channel.clone(), credential, tenant).unwrap()
}

async fn await_held_commit(pool: &PgPool) {
    timeout(CALL, async {
        loop {
            let holding: bool = sqlx::query_scalar(
                "SELECT EXISTS (
                   SELECT FROM pg_locks l JOIN pg_stat_activity a ON a.pid=l.pid
                   WHERE a.datname=current_database() AND a.query='COMMIT'
                     AND l.locktype='advisory' AND NOT l.granted
                 )",
            )
            .fetch_one(pool)
            .await
            .unwrap();
            if holding {
                return;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

async fn inbox(pool: &PgPool) -> Vec<(String, String, Uuid, Vec<u8>, String)> {
    sqlx::query_as(
        "SELECT tenant, source, message_id, envelope, status
         FROM raddle_jobs WHERE destination=$1 ORDER BY sequence",
    )
    .bind(INBOX)
    .fetch_all(pool)
    .await
    .unwrap()
}

fn stored(tenant: &str, envelope: &Envelope) -> (String, String, Uuid, Vec<u8>, String) {
    (
        tenant.to_owned(),
        "invoice-service".into(),
        envelope.id(),
        envelope.to_vec().unwrap(),
        "ready".into(),
    )
}

#[sqlx::test(migrations = false)]
#[ignore = "requires a disposable Unix-socket PostgreSQL cluster in DATABASE_URL"]
async fn native_peer_crosses_processes_and_retries_outbox_after_receiver_restart(pool: PgPool) {
    assert!(pool.connect_options().get_socket().is_some());
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    sqlx::raw_sql(
        "CREATE FUNCTION hold_invoice_commit() RETURNS trigger LANGUAGE plpgsql AS $$
           BEGIN PERFORM pg_advisory_xact_lock(6920); RETURN NEW; END;
         $$;
         CREATE CONSTRAINT TRIGGER hold_invoice_commit AFTER INSERT ON raddle_jobs
           DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.destination = 'invoice-inbox')
           EXECUTE FUNCTION hold_invoice_commit();",
    )
    .execute(&pool)
    .await
    .unwrap();
    let receiver = Receiver::start(&pool, "127.0.0.1:0".parse().unwrap()).await;
    let address = receiver.address;
    let channel = Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_timeout(CALL)
        .connect()
        .await
        .unwrap();
    let peer = PeerClient::new(
        [
            ("peer-a".into(), endpoint(&channel, "fixture-a", "tenant-a")),
            ("peer-b".into(), endpoint(&channel, "fixture-b", "tenant-b")),
            ("bad-peer".into(), endpoint(&channel, "unknown", "tenant-a")),
        ],
        CALL,
    )
    .unwrap();
    peer.ping("peer-a").await.unwrap();
    assert!(matches!(
        peer.send("bad-peer", &envelope::<2>("bad-auth")).await,
        Err(PeerError::Rpc(error)) if error.status().code() == Code::Unauthenticated
    ));
    let first = envelope::<2>("A-100");
    let unknown = envelope::<3>("unregistered-version");
    let last = envelope::<2>("A-102");
    let mut lock = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(6920)")
        .execute(&mut *lock)
        .await
        .unwrap();
    let batch = tokio::spawn({
        let peer = peer.clone();
        let messages = [first.clone(), unknown.clone(), last.clone()];
        async move { peer.send_batch("peer-a", &messages).await }
    });
    await_held_commit(&pool).await;
    assert!(!batch.is_finished());
    assert!(inbox(&pool).await.is_empty());
    println!("receiver COMMIT was blocked; no receipt or visible custody");
    lock.commit().await.unwrap();
    assert_eq!(
        timeout(WAIT, batch).await.unwrap().unwrap().unwrap(),
        [Delivery::Accepted, Delivery::Rejected, Delivery::Accepted]
    );
    assert_eq!(
        inbox(&pool).await,
        [stored("tenant-a", &first), stored("tenant-a", &last)]
    );

    // Protobuf is the outer RPC framing. Protobuf application bytes alone are
    // not the canonical Raddle envelope, even inside the proper RPC message.
    let mut raw = RawPeer::new(channel);
    let mut call = GrpcCall::new("fixture-a", CALL).unwrap();
    let request = call.request(EnvelopeFrame {
        envelope: CallRequest {
            message: None,
            reply_contract: Quote::NAME.into(),
        }
        .encode_to_vec(),
    });
    let receipt = call.finish(raw.send(request)).await.unwrap().into_inner();
    assert_eq!(receipt.disposition(), Disposition::Rejected);
    assert_eq!(inbox(&pool).await.len(), 2);
    assert!(matches!(
        peer.invoke("peer-a", &unknown, Quote::NAME).await,
        Err(PeerError::Rpc(error)) if error.status().code() == Code::NotFound
    ));
    let quote = peer.invoke("peer-b", &first, Quote::NAME).await.unwrap();
    assert_eq!(quote.correlation_id(), Some(first.id()));
    assert_eq!(quote.causation_id(), Some(first.id()));
    assert_eq!(
        quote.decode::<Quote>().unwrap(),
        Quote {
            tenant: "tenant-b".into(),
            number: "A-100".into(),
            total_cents: 1950
        }
    );
    assert_eq!(
        peer.send("peer-b", &first).await.unwrap(),
        Delivery::Accepted
    );
    println!("native payload, route refusal, inline reply and per-tenant custody verified");

    receiver.stop().await;
    assert!(peer.ping("peer-a").await.is_err());
    let delayed = envelope::<2>("A-103");
    let mut scope = store.begin().await.unwrap();
    let job = scope
        .stage(
            "invoice-sender",
            "tenant-a",
            &delayed,
            &[JobDelivery::new(DeliveryKind::Remote, "peer-a", Utc::now())],
        )
        .await
        .unwrap()[0];
    scope.commit(Utc::now()).await.unwrap();
    let policy =
        RetryPolicy::try_new(Duration::from_millis(1), Duration::from_millis(10), CALL).unwrap();
    let worker = OutboxWorker::new(store.clone(), peer.clone(), policy);
    assert_eq!(worker.run_once(1).await.unwrap(), 1);
    let pending = store.inspect("tenant-a", job).await.unwrap().unwrap();
    assert_eq!((pending.status, pending.attempts), (JobStatus::Ready, 1));
    assert_eq!(inbox(&pool).await.len(), 3);

    let restarted = Receiver::start(&pool, address).await;
    assert_eq!(restarted.address, address);
    timeout(WAIT, async {
        while peer.ping("peer-a").await.is_err() {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(worker.run_once(1).await.unwrap(), 1);
    let done = store.inspect("tenant-a", job).await.unwrap().unwrap();
    assert_eq!((done.status, done.attempts), (JobStatus::Completed, 2));
    assert_eq!(
        peer.send("peer-a", &first).await.unwrap(),
        Delivery::Accepted
    );
    let conflicting = first
        .rebody(&invoice::<2>("different-invoice"), Default::default())
        .unwrap();
    assert_eq!(
        peer.send("peer-a", &conflicting).await.unwrap(),
        Delivery::Rejected
    );
    assert_eq!(
        inbox(&pool).await,
        [
            stored("tenant-a", &first),
            stored("tenant-a", &last),
            stored("tenant-b", &first),
            stored("tenant-a", &delayed),
        ]
    );
    restarted.stop().await;
    println!(
        "same channel reconnected; outbox settled only after receipt; restart retained deduplication"
    );
}
