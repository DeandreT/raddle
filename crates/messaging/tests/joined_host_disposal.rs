//! Public Host shutdown across buffered custody, durable work and database queries.
#![allow(clippy::unwrap_used)]

use std::{sync::Arc, time::Duration};

use chrono::Utc;
use raddle::{
    RuntimeBuilder,
    transport::{Transport, TransportError},
    wire::{Codecs, Envelope, WireMessage},
};
use raddle_host::{Host, HostError, PollSettings, RestartPolicy, ServiceState};
use raddle_messaging::{
    BusBuilder, LocalQueue, QueueError, QueueMode, QueueSettings, TrustedOrigin,
};
use raddle_postgres::{
    Delivery, DeliveryKind, HandlerFailure, JobStatus, OutboxWorker, RetryPolicy, Store, Worker,
    cluster::{AgentSpec, Cluster, ClusterOptions},
};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::sync::Notify;

const WAIT: Duration = Duration::from_secs(15);

#[derive(Deserialize, Serialize)]
struct Work(i32);

impl WireMessage for Work {
    const NAME: &'static str = "test.joined-host-disposal";
    const VERSION: u32 = 1;
}

#[derive(Default)]
struct Gate {
    entered: Notify,
    release: Notify,
}

struct Unconfirmed(Arc<Notify>);

impl Transport for Unconfirmed {
    async fn publish(&self, _: &str, _: &Envelope) -> Result<(), TransportError> {
        self.0.notify_one();
        std::future::pending().await
    }
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn host_joins_buffered_drain_durable_polls_membership_and_statistics_before_pool_close(
    observer: PgPool,
) {
    let owned_pool = PgPoolOptions::new()
        .max_connections(8)
        .connect_with((*observer.connect_options()).clone())
        .await
        .unwrap();
    sqlx::query("CREATE TABLE host_joined_effect(id integer PRIMARY KEY)")
        .execute(&observer)
        .await
        .unwrap();
    let store = Store::new(owned_pool.clone());
    let mut root = store.begin().await.unwrap();
    let jobs = root
        .stage(
            "fixture",
            "tenant",
            &Envelope::encode(&Work(3)).unwrap(),
            &[
                Delivery::new(DeliveryKind::Local, "inbox", Utc::now()),
                Delivery::new(DeliveryKind::Remote, "outbox", Utc::now()),
            ],
        )
        .await
        .unwrap();
    root.commit(Utc::now()).await.unwrap();

    let mut host = Host::new(WAIT).unwrap();
    let (queue, runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Buffered,
        capacity: 2,
        parallelism: 1,
    })
    .unwrap();
    runner.attach(&mut host, "buffered").unwrap();
    assert!(matches!(
        host.messaging_service("buffered", RestartPolicy::NEVER, |_| async { Ok(()) }),
        Err(HostError::Invalid(_))
    ));
    let buffered = Arc::new(Gate::default());
    let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
    bus.local("buffered", queue.clone()).unwrap();
    bus.handle("buffered", {
        let (gate, pool) = (buffered.clone(), owned_pool.clone());
        move |work: Work, _| {
            let (gate, pool) = (gate.clone(), pool.clone());
            async move {
                if work.0 == 1 {
                    gate.entered.notify_one();
                    gate.release.notified().await;
                }
                sqlx::query("INSERT INTO host_joined_effect VALUES ($1)")
                    .bind(work.0)
                    .execute(&pool)
                    .await
                    .map_err(|_| QueueError::Handler)?;
                Ok(())
            }
        }
    })
    .unwrap();
    let bus = bus.build();

    let durable = Arc::new(Gate::default());
    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    worker
        .handle("inbox", Codecs::default(), {
            let gate = durable.clone();
            move |work: Work, scope| {
                let gate = gate.clone();
                Box::pin(async move {
                    gate.entered.notify_one();
                    gate.release.notified().await;
                    sqlx::query("INSERT INTO host_joined_effect VALUES ($1)")
                        .bind(work.0)
                        .execute(scope.connection())
                        .await
                        .map_err(|_| HandlerFailure::Retry)?;
                    Ok(())
                })
            }
        })
        .unwrap();
    let settings = PollSettings::new(4, Duration::from_secs(30)).unwrap();
    let worker = Arc::new(worker);
    host.messaging_service("inbox", RestartPolicy::NEVER, move |context| {
        let worker = worker.clone();
        async move { raddle_host::postgres_worker(&worker, settings, context).await }
    })
    .unwrap();
    let sending = Arc::new(Notify::new());
    let publisher = Arc::new(OutboxWorker::new(
        store.clone(),
        Unconfirmed(sending.clone()),
        RetryPolicy::default(),
    ));
    host.messaging_service("outbox", RestartPolicy::NEVER, move |context| {
        let publisher = publisher.clone();
        async move { raddle_host::postgres_outbox(&publisher, settings, context).await }
    })
    .unwrap();

    let options = ClusterOptions::new(
        "joined-host",
        &["worker"],
        vec![AgentSpec::leader("worker").unwrap()],
    )
    .unwrap();
    let cluster = Cluster::connect(owned_pool.clone(), options.clone())
        .await
        .unwrap();
    let observe_cluster = Cluster::connect(observer.clone(), options).await.unwrap();
    let membership_ready = Arc::new(Notify::new());
    host.cluster_service("membership", RestartPolicy::NEVER, {
        let ready = membership_ready.clone();
        move |mut context| {
            let (cluster, ready) = (cluster.clone(), ready.clone());
            async move {
                let member = cluster.register("joined", &["worker"]).await.unwrap();
                context.set_ready(true);
                ready.notify_one();
                context.cancelled().await;
                cluster.leave(&member).await.unwrap();
                Ok(())
            }
        }
    })
    .unwrap();
    let statistics = Arc::new(Gate::default());
    let sampled = Arc::new(Notify::new());
    host.service("statistics", RestartPolicy::NEVER, {
        let (gate, sampled, store) = (statistics.clone(), sampled.clone(), store.clone());
        move |mut context| {
            let (gate, sampled, store) = (gate.clone(), sampled.clone(), store.clone());
            async move {
                store.statistics("tenant").await.unwrap();
                context.set_ready(true);
                sampled.notify_one();
                context.cancelled().await;
                gate.entered.notify_one();
                gate.release.notified().await;
                store.statistics("tenant").await.unwrap();
                Ok(())
            }
        }
    })
    .unwrap();

    let handle = host.handle();
    let joined = tokio::spawn(host.run());
    let origin = || TrustedOrigin::authenticated("tenant", "fixture", None).unwrap();
    bus.send_to("buffered", &Work(1), origin()).await.unwrap();
    for ready in [
        &buffered.entered,
        &durable.entered,
        &sending,
        &membership_ready,
        &sampled,
    ] {
        tokio::time::timeout(WAIT, ready.notified()).await.unwrap();
    }
    queue.pause().unwrap();
    bus.send_to("buffered", &Work(2), origin()).await.unwrap();
    assert_eq!(queue.snapshot().buffered, 1);
    assert_eq!(observe_cluster.members(1).await.unwrap().len(), 1);
    handle.shutdown();
    handle.shutdown();
    tokio::time::timeout(WAIT, statistics.entered.notified())
        .await
        .unwrap();
    assert!(!joined.is_finished());
    assert!(!owned_pool.is_closed());
    buffered.release.notify_one();
    durable.release.notify_one();
    statistics.release.notify_one();
    tokio::time::timeout(WAIT, joined)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(
        handle
            .snapshot()
            .services
            .iter()
            .all(|service| service.state == ServiceState::Stopped)
    );
    assert!(bus.send_to("buffered", &Work(4), origin()).await.is_err());
    owned_pool.close().await;
    assert!(owned_pool.is_closed());

    let effects: Vec<i32> = sqlx::query_scalar("SELECT id FROM host_joined_effect ORDER BY id")
        .fetch_all(&observer)
        .await
        .unwrap();
    assert_eq!(effects, [1, 2, 3]);
    assert!(observe_cluster.members(1).await.unwrap().is_empty());
    let store = Store::new(observer);
    let inbox = store.inspect("tenant", jobs[0]).await.unwrap().unwrap();
    let outbox = store.inspect("tenant", jobs[1]).await.unwrap().unwrap();
    assert_eq!((inbox.status, inbox.attempts), (JobStatus::Completed, 1));
    assert_eq!((outbox.status, outbox.attempts), (JobStatus::Ready, 0));
    assert_eq!(outbox.last_error, None);
    println!(
        "joined paused buffer, inbox commit, unconfirmed outbox release, membership leave, and final sample before pool close"
    );
}
