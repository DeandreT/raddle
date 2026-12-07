//! Host admission and explicitly triggered work through the PostgreSQL runtime.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::{TimeDelta, Utc};
use raddle::{
    transport::{Transport, TransportError},
    wire::{Codecs, Envelope, WireMessage},
};
use raddle_host::{
    Host, HostDurabilityError, HostError, PollSettings, RestartPolicy, RuntimeMode, ServiceFailure,
    postgres_worker,
};
use raddle_postgres::{
    Delivery, DeliveryKind, DurabilityPass, DurabilityStore, HandlerFailure, JobStatus,
    RetryPolicy, Store, Worker,
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

const GRACE: Duration = Duration::from_secs(10);
const TENANT: &str = "fixture";
const INBOX: &str = "orders";

#[derive(Serialize, Deserialize)]
struct Order(i32);
impl WireMessage for Order {
    const NAME: &'static str = "test.serverless-host-order";
    const VERSION: u32 = 1;
}

struct UnusedSender;
impl Transport for UnusedSender {
    async fn publish(&self, _: &str, _: &Envelope) -> Result<(), TransportError> {
        panic!("fixture contains no outgoing work");
    }
}

#[tokio::test]
async fn mode_controls_service_registration_without_disabling_application_services() {
    for (mode, messaging, cluster) in [
        (RuntimeMode::Balanced, true, true),
        (RuntimeMode::Solo, true, false),
        (RuntimeMode::MediatorOnly, false, false),
        (RuntimeMode::Serverless, false, false),
        (RuntimeMode::ServerlessWithOutbox, false, false),
    ] {
        let mut host = Host::with_mode(mode, GRACE).unwrap();
        let handle = host.handle();
        let (sender, mut started) = tokio::sync::mpsc::unbounded_channel();
        let application = sender.clone();
        host.service("application", RestartPolicy::NEVER, move |context| {
            application.send(("application", context.mode())).unwrap();
            async { Ok(()) }
        })
        .unwrap();
        let local = sender.clone();
        let local_admission = host.messaging_service("messaging", RestartPolicy::NEVER, move |c| {
            local.send(("messaging", c.mode())).unwrap();
            async { Ok(()) }
        });
        assert_eq!(local_admission.is_ok(), messaging);
        let cluster_admission = host.cluster_service("cluster", RestartPolicy::NEVER, move |c| {
            sender.send(("cluster", c.mode())).unwrap();
            async { Ok(()) }
        });
        assert_eq!(cluster_admission.is_ok(), cluster);
        assert_eq!(handle.mode(), mode);
        assert!(started.try_recv().is_err());
        host.run().await.unwrap();
        let mut calls = Vec::new();
        while let Ok((label, observed_mode)) = started.try_recv() {
            assert_eq!(observed_mode, mode);
            calls.push(label);
        }
        calls.sort_unstable();
        let mut expected = vec!["application"];
        if cluster {
            expected.push("cluster");
        }
        if messaging {
            expected.push("messaging");
        }
        assert_eq!(calls, expected);
    }
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn only_serverless_with_outbox_can_trigger_durable_inbox_work(pool: PgPool) {
    sqlx::query("CREATE TABLE orders_done (id integer PRIMARY KEY)")
        .execute(&pool)
        .await
        .unwrap();
    let store = Store::new(pool.clone());
    let mut scope = store.begin().await.unwrap();
    let now = Utc::now();
    let mut jobs = Vec::new();
    for (value, available) in [(1, now), (2, now + TimeDelta::hours(1))] {
        jobs.push(
            scope
                .stage_received(
                    "http",
                    TENANT,
                    &Envelope::encode(&Order(value)).unwrap(),
                    &[Delivery::new(DeliveryKind::Local, INBOX, available)],
                )
                .await
                .unwrap()[0],
        );
    }
    scope.commit(now).await.unwrap();
    let mut pass = DurabilityPass::new(store.clone(), UnusedSender, RetryPolicy::default());
    pass.inbox()
        .handle::<Order, _>(INBOX, Codecs::default(), |order, scope| {
            Box::pin(async move {
                sqlx::query("INSERT INTO orders_done(id) VALUES($1)")
                    .bind(order.0)
                    .execute(scope.connection())
                    .await
                    .map_err(|_| HandlerFailure::Retry)?;
                Ok(())
            })
        })
        .unwrap();
    let stores = [DurabilityStore {
        name: "primary",
        pass: &pass,
        retention: None,
        extensions: &[],
    }];
    for mode in [
        RuntimeMode::Balanced,
        RuntimeMode::Solo,
        RuntimeMode::MediatorOnly,
        RuntimeMode::Serverless,
    ] {
        let host = Host::with_mode(mode, GRACE).unwrap();
        assert!(matches!(
            host.handle().run_durability_pass(&stores, 8, GRACE).await,
            Err(HostDurabilityError::Mode(actual)) if actual == mode
        ));
    }
    let mut host = Host::with_mode(RuntimeMode::ServerlessWithOutbox, GRACE).unwrap();
    let handle = host.handle();
    let settings = PollSettings::new(8, Duration::from_millis(20)).unwrap();
    host.service("legacy-wrapper", RestartPolicy::NEVER, {
        let store = store.clone();
        move |context| {
            let worker = Worker::new(store.clone(), RetryPolicy::default());
            async move { postgres_worker(&worker, settings, context).await }
        }
    })
    .unwrap();
    assert!(matches!(
        host.run().await,
        Err(HostError::ServiceFailed {
            failure: ServiceFailure::Permanent,
            ..
        })
    ));
    for &job in &jobs {
        let job = store.inspect(TENANT, job).await.unwrap().unwrap();
        assert_eq!((job.status, job.attempts), (JobStatus::Ready, 0));
    }

    let trigger = Host::with_mode(RuntimeMode::ServerlessWithOutbox, GRACE)
        .unwrap()
        .handle();
    let report = trigger
        .run_durability_pass(&stores, 8, GRACE)
        .await
        .unwrap();
    assert_eq!(report.stores[0].0, "primary");
    assert!(!report.has_more_work());
    let handled: Vec<i32> = sqlx::query_scalar("SELECT id FROM orders_done")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(handled, [1]);
    let due = store.inspect(TENANT, jobs[0]).await.unwrap().unwrap();
    let future = store.inspect(TENANT, jobs[1]).await.unwrap().unwrap();
    assert_eq!((due.status, due.attempts), (JobStatus::Completed, 1));
    assert_eq!((future.status, future.attempts), (JobStatus::Ready, 0));
    assert!(!trigger.snapshot().running);
    assert!(!handle.snapshot().running);
}
