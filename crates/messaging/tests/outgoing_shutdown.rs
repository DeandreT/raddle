//! Host-owned outgoing cancellation and recovery over real TCP and PostgreSQL.
#![allow(clippy::unwrap_used)]

use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use raddle::RuntimeBuilder;
use raddle::transport::TransportError;
use raddle::wire::{Envelope, WireMessage};
use raddle_host::{Host, HostError, HostHandle, PollSettings, RestartPolicy, postgres_outbox};
use raddle_messaging::{BusBuilder, BusError, TrustedOrigin};
use raddle_policies::{CircuitBreaker, CircuitOptions, ErrorFilter};
use raddle_postgres::{Delivery, DeliveryKind, OutboxWorker, RetryPolicy, Store};
use raddle_tcp::{Consumer, Delivery as Ack, Endpoint, Limits, Peer, Publisher, Receiver};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[path = "outgoing_shutdown/sending_policy.rs"]
mod sending_policy;

const GRACE: Duration = Duration::from_secs(5);
const LIMIT: Duration = Duration::from_secs(15);
const TRANSPORT_BUDGET: Duration = Duration::from_secs(45);
const OUTBOX: &str = "outbox";

#[derive(Serialize, Deserialize)]
struct Work(u32);

impl WireMessage for Work {
    const NAME: &'static str = "test.outgoing-shutdown";
    const VERSION: u32 = 1;
}

struct Received {
    envelope: Envelope,
    at: DateTime<Utc>,
    ack: oneshot::Sender<Ack>,
}

struct Gate(mpsc::Sender<Received>);

impl Consumer for Gate {
    async fn accept(&self, _: Peer, envelope: Envelope) -> Ack {
        let (ack, command) = oneshot::channel();
        self.0
            .send(Received {
                envelope,
                at: Utc::now(),
                ack,
            })
            .await
            .unwrap();
        command.await.unwrap_or(Ack::Retry)
    }
}

struct TcpFixture {
    address: SocketAddr,
    frames: mpsc::Receiver<Received>,
    stop: CancellationToken,
    task: JoinHandle<Result<(), raddle_tcp::Error>>,
}

impl TcpFixture {
    async fn start() -> Self {
        let receiver = Receiver::bind("127.0.0.1:0".parse().unwrap(), limits())
            .await
            .unwrap();
        let address = receiver.local_addr().unwrap();
        let (sender, frames) = mpsc::channel(8);
        let stop = CancellationToken::new();
        let task = tokio::spawn(receiver.run(Arc::new(Gate(sender)), stop.clone()));
        Self {
            address,
            frames,
            stop,
            task,
        }
    }

    fn publisher(&self, alias: &str) -> Publisher {
        let endpoint = Endpoint::try_new("127.0.0.1", self.address.port()).unwrap();
        Publisher::try_new([(alias.to_owned(), endpoint)].into(), limits()).unwrap()
    }

    async fn next(&mut self) -> Received {
        timeout(LIMIT, self.frames.recv()).await.unwrap().unwrap()
    }

    fn assert_no_extra_frame(&mut self) {
        assert!(matches!(
            self.frames.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }

    async fn stop(self) {
        self.stop.cancel();
        timeout(GRACE, self.task).await.unwrap().unwrap().unwrap();
    }
}

fn limits() -> Limits {
    Limits {
        deadline: TRANSPORT_BUDGET,
        ..Limits::default()
    }
}

fn start_outbox(
    store: &Store,
    tcp: &TcpFixture,
    policy: RetryPolicy,
) -> (HostHandle, JoinHandle<Result<(), HostError>>) {
    let worker = Arc::new(OutboxWorker::new(
        store.clone(),
        tcp.publisher(OUTBOX),
        policy,
    ));
    let mut host = Host::new(GRACE).unwrap();
    let poll = PollSettings::new(4, Duration::from_millis(25)).unwrap();
    host.service(OUTBOX, RestartPolicy::NEVER, move |context| {
        let worker = worker.clone();
        async move { postgres_outbox(&worker, poll, context).await }
    })
    .unwrap();
    (host.handle(), tokio::spawn(host.run()))
}

async fn join_host(stop: HostHandle, task: JoinHandle<Result<(), HostError>>) {
    stop.shutdown();
    timeout(GRACE, task).await.unwrap().unwrap().unwrap();
}

async fn stage(store: &Store, work: u32, attempts: u32) -> (Uuid, Envelope) {
    let envelope = Envelope::encode(&Work(work)).unwrap();
    let mut delivery = Delivery::new(DeliveryKind::Remote, OUTBOX, Utc::now());
    delivery.max_attempts = attempts;
    let mut scope = store.begin().await.unwrap();
    let ids = scope
        .stage_received("source", "tenant", &envelope, &[delivery])
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    (ids[0], envelope)
}

#[derive(Debug, PartialEq, Eq, sqlx::FromRow)]
struct Job {
    status: String,
    attempts: i32,
    last_error: Option<String>,
    available_at: DateTime<Utc>,
    generation: i64,
    owner: Option<Uuid>,
    lease_until: Option<DateTime<Utc>>,
}

async fn job(pool: &PgPool, id: Uuid) -> Job {
    timeout(
        GRACE,
        sqlx::query_as(
            "SELECT status,attempts,last_error,available_at,generation,owner,lease_until
             FROM raddle_jobs WHERE tenant='tenant' AND id=$1",
        )
        .bind(id)
        .fetch_one(pool),
    )
    .await
    .unwrap()
    .unwrap()
}

async fn wait_for_status(pool: &PgPool, id: Uuid, expected: &str) -> Job {
    timeout(LIMIT, async {
        loop {
            let observed = job(pool, id).await;
            if observed.status == expected {
                break observed;
            }
            assert_ne!(observed.status, "dead", "{observed:?}");
            sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap()
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn hosted_outbox_stop_preserves_unconfirmed_send_and_cooldown(pool: PgPool) {
    let store = Store::new(pool.clone());
    let mut tcp = TcpFixture::start().await;
    let cooldown = Duration::from_secs(8);
    let policy = RetryPolicy::try_new(cooldown, cooldown, TRANSPORT_BUDGET).unwrap();

    let (id, original) = stage(&store, 1, 1).await;
    let initial = job(&pool, id).await;
    let (handle, task) = start_outbox(&store, &tcp, policy);
    let unconfirmed = tcp.next().await;
    assert_eq!(
        unconfirmed.envelope.to_vec().unwrap(),
        original.to_vec().unwrap()
    );
    let active = job(&pool, id).await;
    assert_eq!(active.status, "active");
    assert_eq!(active.attempts, 1);
    // Stop after the peer read the frame, before it returns any disposition.
    join_host(handle, task).await;
    assert_eq!(
        job(&pool, id).await,
        Job {
            generation: active.generation,
            ..initial
        }
    );
    tcp.assert_no_extra_frame();
    // End that held peer invocation without asserting external acceptance.
    drop(unconfirmed);

    let (handle, task) = start_outbox(&store, &tcp, policy);
    let recovered = tcp.next().await;
    assert_eq!(
        recovered.envelope.to_vec().unwrap(),
        original.to_vec().unwrap()
    );
    recovered.ack.send(Ack::Accepted).unwrap();
    let settled = wait_for_status(&pool, id, "completed").await;
    assert_eq!(settled.attempts, 1);
    assert_eq!(settled.generation, active.generation + 1);
    join_host(handle, task).await;

    let (control, original) = stage(&store, 2, 2).await;
    let (handle, task) = start_outbox(&store, &tcp, policy);
    let failed = tcp.next().await;
    assert_eq!(failed.envelope.id(), original.id());
    failed.ack.send(Ack::Retry).unwrap();
    let scheduled = wait_for_status(&pool, control, "ready").await;
    assert_eq!(scheduled.attempts, 1);
    assert_eq!(scheduled.last_error.as_deref(), Some("publish-failed"));
    assert!(scheduled.available_at > Utc::now(), "{scheduled:?}");
    join_host(handle, task).await;
    assert_eq!(job(&pool, control).await, scheduled);
    tcp.assert_no_extra_frame();

    let (handle, task) = start_outbox(&store, &tcp, policy);
    let retry = tcp.next().await;
    assert!(retry.at >= scheduled.available_at);
    assert_eq!(retry.envelope.to_vec().unwrap(), original.to_vec().unwrap());
    let active = job(&pool, control).await;
    assert_eq!(active.attempts, 2);
    join_host(handle, task).await;
    assert_eq!(
        job(&pool, control).await,
        Job {
            generation: active.generation,
            ..scheduled
        }
    );
    tcp.assert_no_extra_frame();
    drop(retry);

    let (handle, task) = start_outbox(&store, &tcp, policy);
    let recovered = tcp.next().await;
    assert_eq!(
        recovered.envelope.to_vec().unwrap(),
        original.to_vec().unwrap()
    );
    recovered.ack.send(Ack::Accepted).unwrap();
    let settled = wait_for_status(&pool, control, "completed").await;
    assert_eq!(settled.attempts, 2);
    assert!(settled.last_error.is_none());
    join_host(handle, task).await;
    tcp.assert_no_extra_frame();

    let (fenced, original) = stage(&store, 3, 3).await;
    let (handle, task) = start_outbox(&store, &tcp, policy);
    let old = tcp.next().await;
    assert_eq!(old.envelope.id(), original.id());
    let generation = job(&pool, fenced).await.generation;
    // Force only this fixture lease to expire while the old TCP send is held.
    // Claim normally from a separate store so actual generation fencing applies.
    sqlx::query("UPDATE raddle_jobs SET lease_until=clock_timestamp() WHERE id=$1")
        .bind(fenced)
        .execute(&pool)
        .await
        .unwrap();
    let successor = store
        .claim_for(
            DeliveryKind::Remote,
            OUTBOX,
            1,
            TRANSPORT_BUDGET,
            Utc::now(),
        )
        .await
        .unwrap();
    assert_eq!(successor.len(), 1);
    assert_eq!(successor[0].id(), fenced);
    let held = job(&pool, fenced).await;
    assert_eq!(held.generation, generation + 1);
    join_host(handle, task).await;
    assert_eq!(job(&pool, fenced).await, held);
    tcp.assert_no_extra_frame();
    drop(old);
    tcp.stop().await;
}

#[tokio::test(start_paused = true)]
async fn excluded_unroutable_sends_neither_trip_nor_dilute_the_hosted_sender_circuit() {
    use raddle::transport::Transport;

    struct Script(Arc<Mutex<Vec<u32>>>);
    impl Transport for Script {
        async fn publish(
            &self,
            destination: &str,
            envelope: &Envelope,
        ) -> Result<(), TransportError> {
            assert_eq!(destination, OUTBOX);
            let Work(n) = envelope.decode::<Work>().unwrap();
            self.0.lock().unwrap().push(n);
            match n {
                1 | 3 | 6 => Err(TransportError::Unroutable),
                2 | 4 | 7 => Err(TransportError::Transient),
                _ => Ok(()),
            }
        }
    }

    let pause = Duration::from_secs(5);
    let circuit = CircuitBreaker::new(CircuitOptions {
        minimum_samples: 2,
        failure_basis_points: 10_000,
        pause,
        include: ErrorFilter::typed::<TransportError>(),
        exclude: Some(ErrorFilter::predicate(|error| {
            error.downcast_ref() == Some(&TransportError::Unroutable)
        })),
        ..Default::default()
    })
    .unwrap();
    let host = Host::new(GRACE).unwrap();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder
        .remote_for_host(OUTBOX, Script(calls.clone()), &host.handle(), Some(circuit))
        .unwrap();
    let bus = builder.build();
    let origin = TrustedOrigin::authenticated("tenant", "source", None).unwrap();
    // A missing application route never reaches the configured publisher.
    assert!(matches!(
        bus.send(&Work(0), origin.clone()).await,
        Err(BusError::NoRoute)
    ));
    assert!(calls.lock().unwrap().is_empty());
    let send = |n| {
        let origin = origin.clone();
        let bus = &bus;
        async move { bus.send_to(OUTBOX, &Work(n), origin).await }
    };

    // Counting an exclusion as a failure would pause too early. Counting it
    // as a success would prevent the two network failures reaching 100%.
    for (n, expected) in [
        (1, TransportError::Unroutable),
        (2, TransportError::Transient),
        (3, TransportError::Unroutable),
        (4, TransportError::Transient),
    ] {
        assert!(matches!(send(n).await, Err(BusError::Transport(error)) if error == expected));
    }
    assert!(matches!(send(5).await, Err(BusError::SendingPaused)));
    tokio::time::advance(pause).await;
    // An excluded probe releases the slot without resetting the circuit.
    assert!(matches!(
        send(6).await,
        Err(BusError::Transport(TransportError::Unroutable))
    ));
    assert!(matches!(
        send(7).await,
        Err(BusError::Transport(TransportError::Transient))
    ));
    assert!(matches!(send(8).await, Err(BusError::SendingPaused)));
    tokio::time::advance(pause).await;
    send(9).await.unwrap();
    send(10).await.unwrap();
    assert_eq!(*calls.lock().unwrap(), [1, 2, 3, 4, 6, 7, 9, 10]);
}

#[derive(Clone, Default)]
struct SendEvents(Arc<Mutex<Vec<tracing::Level>>>);

impl tracing::Subscriber for SendEvents {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.target().ends_with("bus::hosted_publish")
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        self.0.lock().unwrap().push(*event.metadata().level());
    }
}

#[tokio::test]
async fn volatile_host_send_warns_on_stop_and_only_runtime_error_trips_circuit() {
    let events = SendEvents::default();
    let _events = tracing::subscriber::set_default(events.clone());
    let mut tcp = TcpFixture::start().await;
    let mut host = Host::new(GRACE).unwrap();
    let handle = host.handle();
    let samples = Arc::new(AtomicUsize::new(0));
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    for alias in ["control", "stopping"] {
        let samples = samples.clone();
        let circuit = CircuitBreaker::new(CircuitOptions {
            minimum_samples: 1,
            include: ErrorFilter::predicate(move |error| {
                assert!(error.is::<TransportError>());
                samples.fetch_add(1, Ordering::SeqCst);
                true
            }),
            ..CircuitOptions::default()
        })
        .unwrap();
        builder
            .remote_for_host(alias, tcp.publisher(alias), &handle, Some(circuit))
            .unwrap();
    }
    let bus = builder.build();
    host.service("send", RestartPolicy::NEVER, move |_| {
        let bus = bus.clone();
        async move {
            let origin = TrustedOrigin::authenticated("tenant", "source", None).unwrap();
            assert!(matches!(
                bus.send_to("control", &Work(1), origin.clone()).await,
                Err(BusError::Transport(TransportError::Transient))
            ));
            assert!(matches!(
                bus.send_to("control", &Work(2), origin.clone()).await,
                Err(BusError::SendingPaused)
            ));
            assert!(matches!(
                bus.send_to("stopping", &Work(3), origin.clone()).await,
                Err(BusError::SendInterrupted)
            ));
            assert!(matches!(
                bus.send_to("stopping", &Work(4), origin).await,
                Err(BusError::SendInterrupted)
            ));
            Ok(())
        }
    })
    .unwrap();
    let task = tokio::spawn(host.run());
    let failed = tcp.next().await;
    assert_eq!(failed.envelope.decode::<Work>().unwrap().0, 1);
    failed.ack.send(Ack::Retry).unwrap();
    let unconfirmed = tcp.next().await;
    assert_eq!(unconfirmed.envelope.decode::<Work>().unwrap().0, 3);
    join_host(handle, task).await;
    assert_eq!(samples.load(Ordering::SeqCst), 1);
    assert_eq!(
        *events.0.lock().unwrap(),
        [tracing::Level::ERROR, tracing::Level::WARN]
    );
    tcp.assert_no_extra_frame();
    drop(unconfirmed);
    tcp.stop().await;
}
