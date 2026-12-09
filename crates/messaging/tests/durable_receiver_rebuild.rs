//! The normal hosted receiver rebuilds after a real store failure under load.
#![allow(clippy::unwrap_used)]

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use chrono::Utc;
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_host::{Host, PanicPolicy, PollSettings, RestartPolicy, ServiceState};
use raddle_postgres::{
    Delivery, DeliveryKind, HandlerFailure, JobStatus, RetryPolicy, Store, Worker,
};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::sync::{Notify, mpsc};

#[derive(Deserialize, Serialize)]
struct Work(i32);
impl WireMessage for Work {
    const NAME: &'static str = "test.durable-receiver-rebuild";
    const VERSION: u32 = 1;
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn active_receiver_rebuilds_once_after_owned_pool_failure_without_replaying_committed_work(
    pool: PgPool,
) {
    let connect = || {
        PgPoolOptions::new()
            .max_connections(3)
            .connect_with(pool.connect_options().as_ref().clone())
    };
    let original = connect().await.unwrap();
    let replacement = connect().await.unwrap();
    let store = Store::new(pool.clone());
    sqlx::query("CREATE TABLE rebuilt_receiver_effect(id integer PRIMARY KEY)")
        .execute(&pool)
        .await
        .unwrap();
    let mut scope = store.begin().await.unwrap();
    let mut jobs = Vec::new();
    for number in 1..=3 {
        let ids = scope
            .stage(
                "fixture",
                "tenant",
                &Envelope::encode(&Work(number)).unwrap(),
                &[Delivery::new(DeliveryKind::Local, "inbox", Utc::now())],
            )
            .await
            .unwrap();
        jobs.push(ids[0]);
    }
    scope.commit(Utc::now()).await.unwrap();
    let entered = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let starts = Arc::new(AtomicUsize::new(0));
    let (handled, mut observed) = mpsc::unbounded_channel();
    let mut host = Host::new(Duration::from_secs(15)).unwrap();
    let restart = RestartPolicy::new(
        1,
        Duration::from_millis(50),
        Duration::from_millis(50),
        PanicPolicy::FailFast,
    )
    .unwrap();
    let settings = PollSettings::new(1, Duration::from_millis(10)).unwrap();
    host.messaging_service("inbox", restart, {
        let (original, replacement) = (original.clone(), replacement.clone());
        let (entered, resume, starts) = (entered.clone(), resume.clone(), starts.clone());
        move |context| {
            let (entered, resume, handled) = (entered.clone(), resume.clone(), handled.clone());
            let attempt = starts.fetch_add(1, Ordering::SeqCst) + 1;
            let store = Store::new(if attempt == 1 {
                original.clone()
            } else {
                replacement.clone()
            });
            async move {
                let mut worker = Worker::new(store, RetryPolicy::default());
                worker
                    .handle("inbox", Codecs::default(), move |work: Work, scope| {
                        let (entered, resume, handled) =
                            (entered.clone(), resume.clone(), handled.clone());
                        Box::pin(async move {
                            let first = attempt == 1 && work.0 == 1;
                            if first {
                                entered.notify_one();
                                resume.notified().await;
                            }
                            sqlx::query("INSERT INTO rebuilt_receiver_effect VALUES ($1)")
                                .bind(work.0)
                                .execute(scope.connection())
                                .await
                                .map_err(|_| HandlerFailure::Retry)?;
                            handled.send((attempt, work.0)).unwrap();
                            Ok(())
                        })
                    })
                    .unwrap();
                raddle_host::postgres_worker(&worker, settings, context).await
            }
        }
    })
    .unwrap();
    let stop = host.handle();
    let joined = tokio::spawn(host.run());
    tokio::time::timeout(Duration::from_secs(15), entered.notified())
        .await
        .unwrap();
    let close = original.close();
    assert!(original.is_closed());
    assert_eq!(starts.load(Ordering::SeqCst), 1);
    assert_eq!(
        store
            .inspect("tenant", jobs[0])
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Active
    );
    for id in &jobs[1..] {
        assert_eq!(
            store.inspect("tenant", *id).await.unwrap().unwrap().status,
            JobStatus::Ready
        );
    }
    resume.notify_one();
    close.await;
    for expected in [(1, 1), (2, 2), (2, 3)] {
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(15), observed.recv())
                .await
                .unwrap(),
            Some(expected)
        );
    }
    stop.shutdown();
    joined.await.unwrap().unwrap();
    assert!(observed.try_recv().is_err());
    assert_eq!(starts.load(Ordering::SeqCst), 2);
    assert_eq!(stop.snapshot().services[0].attempt, 2);
    assert_eq!(stop.snapshot().services[0].state, ServiceState::Stopped);
    for id in jobs {
        let job = store.inspect("tenant", id).await.unwrap().unwrap();
        assert_eq!((job.status, job.attempts), (JobStatus::Completed, 1));
    }
    let effects: Vec<i32> =
        sqlx::query_scalar("SELECT id FROM rebuilt_receiver_effect ORDER BY id")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(effects, [1, 2, 3]);
    replacement.close().await;
    println!(
        "one real PoolClosed receiver failure rebuilt its worker; committed input was not replayed and queued neighbors completed once"
    );
}
