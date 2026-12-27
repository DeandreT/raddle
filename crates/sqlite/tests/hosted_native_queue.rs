//! Public Host discovery and SQLite native queue intake.
#![cfg(feature = "host")]
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::{TimeDelta, Utc};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_host::{Host, RestartPolicy, ServiceState};
use raddle_sqlite::native_queue::{HostedReceiver, Queue, Registry};
use raddle_sqlite::{FailureDisposition, Worker};
use serde::{Deserialize, Serialize};

const WAIT: Duration = Duration::from_secs(15);

#[derive(Deserialize, Serialize)]
struct Order(u32);

impl WireMessage for Order {
    const NAME: &'static str = "hosted.native-order";
    const VERSION: u32 = 1;
}

async fn received<T>(channel: &mut tokio::sync::mpsc::UnboundedReceiver<T>) -> T {
    tokio::time::timeout(WAIT, channel.recv())
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn normal_host_discovers_new_tenant_and_polls_only_the_configured_queue() {
    let directory = tempfile::tempdir().unwrap();
    let master = directory.path().join("master.db");
    let registrar = Registry::open(&master).await.unwrap();
    let listener = Registry::open(&master).await.unwrap();
    let orders = Queue::new("main", "orders").unwrap();
    let reports = Queue::new("main", "reports").unwrap();
    let other_prefix = Queue::new("billing", "orders").unwrap();
    let fixed = registrar
        .register(
            "z-static",
            directory.path().join("static.db"),
            &[orders.clone(), reports.clone(), other_prefix.clone()],
        )
        .await
        .unwrap();
    fixed.store().set_capacity("z-static", 1).await.unwrap();
    let first = Envelope::encode(&Order(1)).unwrap();
    let second = Envelope::encode(&Order(2)).unwrap();
    orders
        .send_batch(fixed.store(), &[first.clone(), second])
        .await
        .unwrap();
    reports.send(fixed.store(), &first).await.unwrap();
    other_prefix.send(fixed.store(), &first).await.unwrap();

    let (enrolled, mut enrollment) = tokio::sync::mpsc::unbounded_channel();
    let (processed, mut effects) = tokio::sync::mpsc::unbounded_channel();
    let receiver = HostedReceiver::new(listener, orders.clone(), "wire-orders", "inbound")
        .unwrap()
        .polling(Duration::from_millis(10), 4)
        .unwrap();
    let mut host = Host::new(WAIT).unwrap();
    receiver
        .register(
            &mut host,
            "sqlite-orders",
            RestartPolicy::NEVER,
            move |tenant, destination| {
                let mut handler = Worker::try_new(tenant.store().clone(), WAIT)?;
                let processed = processed.clone();
                handler.handle::<Order, _>(
                    destination,
                    Codecs::default(),
                    move |order, scope| {
                        let processed = processed.clone();
                        Box::pin(async move {
                            processed
                                .send((scope.tenant().unwrap().to_owned(), order.0))
                                .map_err(|_| FailureDisposition::Reject)?;
                            Ok(())
                        })
                    },
                )?;
                enrolled.send(tenant.name().to_owned()).unwrap();
                Ok(handler)
            },
        )
        .unwrap();
    let handle = host.handle();
    let task = tokio::spawn(host.run());
    assert_eq!(received(&mut enrollment).await, "z-static");
    assert_eq!(received(&mut effects).await, ("z-static".into(), 1));
    assert_eq!(received(&mut effects).await, ("z-static".into(), 2));
    assert!(handle.snapshot().running);

    // This key sorts before the original. It can only be picked up by a new
    // scan, not by the remainder of the current discovery page.
    let dynamic = registrar
        .register("a-dynamic", directory.path().join("dynamic.db"), &[])
        .await
        .unwrap();
    assert_eq!(received(&mut enrollment).await, "a-dynamic");
    let m = Envelope::encode(&Order(3))
        .unwrap()
        .with_header("tenant-id".into(), "z-static".into())
        .unwrap();
    orders
        .schedule(dynamic.store(), &m, Utc::now() - TimeDelta::seconds(1))
        .await
        .unwrap();
    assert_eq!(received(&mut effects).await, ("a-dynamic".into(), 3));
    handle.shutdown();
    tokio::time::timeout(WAIT, task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(handle.snapshot().services[0].state, ServiceState::Stopped);
    assert_eq!(
        fixed
            .store()
            .custody_counts("z-static")
            .await
            .unwrap()
            .handled,
        2
    );
    assert_eq!(
        dynamic
            .store()
            .custody_counts("a-dynamic")
            .await
            .unwrap()
            .handled,
        1
    );
    assert_eq!(
        dynamic
            .store()
            .custody_counts("z-static")
            .await
            .unwrap()
            .handled,
        0
    );
    assert_eq!(
        reports
            .poll_buffered(fixed.store(), Utc::now(), 8)
            .await
            .unwrap()[0]
            .id(),
        first.id()
    );
    assert_eq!(
        other_prefix
            .poll_buffered(fixed.store(), Utc::now(), 8)
            .await
            .unwrap()[0]
            .id(),
        first.id()
    );
}

#[tokio::test]
async fn failing_tenant_admission_does_not_stop_its_hosted_queue_peers() {
    let directory = tempfile::tempdir().unwrap();
    let master = directory.path().join("master.db");
    let registry = Registry::open(&master).await.unwrap();
    let listener = Registry::open(&master).await.unwrap();
    let queue = Queue::new("main", "orders").unwrap();
    let configured = std::slice::from_ref(&queue);
    let unavailable = registry
        .register("a-blocked", directory.path().join("blocked.db"), configured)
        .await
        .unwrap();
    let healthy = registry
        .register("z-healthy", directory.path().join("healthy.db"), configured)
        .await
        .unwrap();
    let mut scope = unavailable.store().begin().await.unwrap();
    sqlx::query(
        "CREATE TRIGGER refuse_admission BEFORE INSERT ON raddle_jobs
         BEGIN SELECT RAISE(ABORT, 'tenant admission unavailable'); END",
    )
    .execute(scope.connection())
    .await
    .unwrap();
    scope.commit(Utc::now()).await.unwrap();

    let blocked = Envelope::encode(&Order(1)).unwrap();
    unavailable.send(&queue, &blocked).await.unwrap();
    healthy
        .send(&queue, &Envelope::encode(&Order(2)).unwrap())
        .await
        .unwrap();
    let (processed, mut effects) = tokio::sync::mpsc::unbounded_channel();
    let receiver = HostedReceiver::new(listener, queue, "orders", "inbound")
        .unwrap()
        .polling(Duration::from_millis(10), 4)
        .unwrap();
    let mut host = Host::new(WAIT).unwrap();
    receiver
        .register(
            &mut host,
            "sqlite-orders",
            RestartPolicy::NEVER,
            move |tenant, destination| {
                let mut worker = Worker::try_new(tenant.store().clone(), WAIT)?;
                let processed = processed.clone();
                worker.handle::<Order, _>(
                    destination,
                    Codecs::default(),
                    move |order, scope| {
                        let processed = processed.clone();
                        Box::pin(async move {
                            processed
                                .send((scope.tenant().unwrap().to_owned(), order.0))
                                .map_err(|_| FailureDisposition::Reject)
                        })
                    },
                )?;
                Ok(worker)
            },
        )
        .unwrap();
    let handle = host.handle();
    let task = tokio::spawn(host.run());
    assert_eq!(received(&mut effects).await, ("z-healthy".into(), 2));
    assert!(handle.snapshot().running);
    assert!(!handle.snapshot().ready);
    assert_eq!(
        unavailable
            .store()
            .custody_counts("a-blocked")
            .await
            .unwrap()
            .handled,
        0
    );

    let mut scope = unavailable.store().begin().await.unwrap();
    sqlx::query("DROP TRIGGER refuse_admission")
        .execute(scope.connection())
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    assert_eq!(received(&mut effects).await, ("a-blocked".into(), 1));
    assert_eq!(handle.snapshot().services[0].attempt, 1);
    handle.shutdown();
    tokio::time::timeout(WAIT, task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        unavailable
            .store()
            .custody_counts("a-blocked")
            .await
            .unwrap()
            .handled,
        1
    );
    assert_eq!(
        healthy
            .store()
            .custody_counts("z-healthy")
            .await
            .unwrap()
            .handled,
        1
    );
}
