//! Independently addressed native queues and persisted tenant-file routing.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::{TimeDelta, Utc};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_sqlite::native_queue::{Queue, Registry};
use raddle_sqlite::{
    CustodyCounts, Delivery, DeliveryKind, Error, FailureDisposition, OutboxWorker, Store, Worker,
};
use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize)]
struct Order(i32);

impl WireMessage for Order {
    const NAME: &'static str = "test.native-order";
    const VERSION: u32 = 1;
}

#[tokio::test]
async fn provisioning_repairs_a_missing_queue_table_and_retains_neighboring_custody() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("repair.db");
    let store = Store::open(&path).await.unwrap();
    store.migrate().await.unwrap();
    let orders = Queue::new("main", "orders").unwrap();
    let reports = Queue::new("main", "reports").unwrap();
    let other_prefix = Queue::new("billing", "orders").unwrap();
    for queue in [&orders, &reports, &other_prefix] {
        queue.provision(&store).await.unwrap();
    }
    let first = Envelope::encode(&Order(1)).unwrap();
    let second = Envelope::encode(&Order(2)).unwrap();
    let retained = Envelope::encode(&Order(3)).unwrap();
    orders
        .send_batch(&store, &[second.clone(), first.clone()])
        .await
        .unwrap();
    reports.send(&store, &retained).await.unwrap();
    other_prefix.send(&store, &retained).await.unwrap();

    let now = Utc::now();
    let due = now + TimeDelta::minutes(1);
    let mut scope = store.begin().await.unwrap();
    scope
        .stage(
            "app",
            "north",
            &retained,
            &[Delivery::new(DeliveryKind::Remote, "publish", now)],
        )
        .await
        .unwrap();
    // The transport uses the hex-encoded queue name in its table names.
    sqlx::query("DROP TABLE raddle_native_queue_6f7264657273_scheduled")
        .execute(scope.connection())
        .await
        .unwrap();
    scope.commit(now).await.unwrap();
    assert!(matches!(
        orders.poll_buffered(&store, now, 8).await,
        Err(Error::Database(_))
    ));

    let reopened = Store::open(&path).await.unwrap();
    orders.provision(&reopened).await.unwrap();
    orders.provision(&reopened).await.unwrap();
    let ready = orders.poll_buffered(&reopened, now, 8).await.unwrap();
    assert_eq!(
        ready.iter().map(Envelope::id).collect::<Vec<_>>(),
        [second.id(), first.id()]
    );
    assert_eq!(ready[0].to_vec().unwrap(), second.to_vec().unwrap());
    orders.schedule(&reopened, &first, due).await.unwrap();
    assert!(
        orders
            .poll_buffered(&reopened, now, 8)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        orders.poll_buffered(&reopened, due, 8).await.unwrap()[0].id(),
        first.id()
    );
    assert_eq!(
        reports.poll_buffered(&reopened, due, 8).await.unwrap()[0].id(),
        retained.id()
    );
    assert_eq!(
        other_prefix.poll_buffered(&reopened, due, 8).await.unwrap()[0].id(),
        retained.id()
    );
    assert_eq!(reopened.custody_counts("north").await.unwrap().outgoing, 1);
}

#[tokio::test]
async fn queues_and_prefixes_keep_ties_and_maintenance_separate_in_one_file() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("shared.db");
    let first_app = Store::open(&path).await.unwrap();
    let second_app = Store::open(&path).await.unwrap();
    first_app.migrate().await.unwrap();
    let orders = Queue::new("main", "orders").unwrap();
    let reports = Queue::new("main", "reports").unwrap();
    let accounting = Queue::new("accounting", "orders").unwrap();
    for queue in [&orders, &reports, &accounting] {
        queue.provision(&first_app).await.unwrap();
    }
    let one = Envelope::encode(&Order(1)).unwrap();
    let two = Envelope::encode(&Order(2)).unwrap();
    orders
        .send_batch(&first_app, &[two.clone(), one.clone()])
        .await
        .unwrap();
    reports.send(&first_app, &one).await.unwrap();
    accounting.send(&first_app, &one).await.unwrap();
    let now = Utc::now();
    let due = now + TimeDelta::minutes(1);
    orders.schedule(&first_app, &two, due).await.unwrap();
    orders.schedule(&first_app, &one, due).await.unwrap();
    orders.provision(&second_app).await.unwrap();
    let ready = orders.poll_buffered(&second_app, now, 16).await.unwrap();
    assert_eq!(
        ready.iter().map(Envelope::id).collect::<Vec<_>>(),
        [two.id(), one.id()]
    );
    assert!(
        orders
            .poll_buffered(&second_app, now, 16)
            .await
            .unwrap()
            .is_empty()
    );
    let promoted = orders.poll_buffered(&second_app, due, 16).await.unwrap();
    assert_eq!(
        promoted.iter().map(Envelope::id).collect::<Vec<_>>(),
        [two.id(), one.id()]
    );

    orders.send(&first_app, &one).await.unwrap();
    assert_eq!(
        orders
            .poll_into(&second_app, "wire-orders", "red", "inbound", now, 16)
            .await
            .unwrap(),
        1
    );
    orders.send(&first_app, &one).await.unwrap();
    orders.schedule(&first_app, &two, due).await.unwrap();
    assert_eq!(orders.purge(&second_app).await.unwrap(), 2);
    assert_eq!(second_app.custody_counts("red").await.unwrap().incoming, 1);
    orders.send(&first_app, &two).await.unwrap();
    orders.schedule(&first_app, &one, due).await.unwrap();
    assert_eq!(
        second_app
            .clear_tenant_custody(&path, "red")
            .await
            .unwrap()
            .deliveries,
        1
    );
    assert_eq!(
        orders.poll_buffered(&second_app, now, 16).await.unwrap()[0].id(),
        two.id()
    );
    assert_eq!(
        orders.poll_buffered(&second_app, due, 16).await.unwrap()[0].id(),
        one.id()
    );
    assert_eq!(
        reports.poll_buffered(&second_app, now, 16).await.unwrap()[0].id(),
        one.id()
    );
    assert_eq!(
        accounting
            .poll_buffered(&second_app, now, 16)
            .await
            .unwrap()[0]
            .id(),
        one.id()
    );
}

#[tokio::test]
async fn static_and_live_tenant_registration_route_only_to_the_authorized_file() {
    let directory = tempfile::tempdir().unwrap();
    let master = directory.path().join("master.db");
    let red_file = directory.path().join("red.db");
    let blue_file = directory.path().join("blue.db");
    let registry = Registry::open(&master).await.unwrap();
    let reader = Registry::open(&master).await.unwrap();
    let orders = Queue::new("main", "orders").unwrap();
    let queues = std::slice::from_ref(&orders);
    registry.register("red", &red_file, queues).await.unwrap();
    assert!(reader.resolve("blue").await.unwrap().is_none());
    assert_eq!(reader.tenants_after(None, 1).await.unwrap(), ["red"]);
    let red = reader.resolve("red").await.unwrap().unwrap();
    let message = Envelope::encode(&Order(42))
        .unwrap()
        .with_header("tenant-id".into(), "blue".into())
        .unwrap();
    let now = Utc::now();
    let timeout = Duration::from_secs(5);
    let mut scope = red.store().begin().await.unwrap();
    scope
        .stage(
            "app",
            red.name(),
            &message,
            &[Delivery::new(DeliveryKind::Remote, "orders", now)],
        )
        .await
        .unwrap();
    scope.commit(now).await.unwrap();
    let outbox =
        OutboxWorker::try_new(red.store().clone(), red.publisher(&orders), timeout).unwrap();
    assert!(outbox.run_once().await.unwrap());
    assert!(!outbox.run_once().await.unwrap());
    registry.register("blue", &blue_file, queues).await.unwrap();
    let discovered = reader.tenants_after(None, 1).await.unwrap();
    assert_eq!(discovered, ["blue"]);
    assert_eq!(
        reader.tenants_after(Some(&discovered[0]), 1).await.unwrap(),
        ["red"]
    );
    let blue = reader.resolve("blue").await.unwrap().unwrap();
    assert!(matches!(
        registry.register("red", &blue_file, queues).await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        registry.register("alias", &blue_file, queues).await,
        Err(Error::Invalid(_))
    ));
    assert_eq!(
        blue.poll_into(&orders, "wire-orders", "inbound", now, 8)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        red.poll_into(&orders, "wire-orders", "inbound", now, 8)
            .await
            .unwrap(),
        1
    );

    // A second confirmed delivery of the same envelope retains the original
    // inbox identity even though its arrival timestamp differs.
    red.send(&orders, &message).await.unwrap();
    assert_eq!(
        red.poll_into(
            &orders,
            "wire-orders",
            "inbound",
            now + TimeDelta::seconds(1),
            8
        )
        .await
        .unwrap(),
        1
    );
    assert_eq!(red.store().custody_counts("red").await.unwrap().incoming, 1);
    assert_eq!(
        red.store().custody_counts("blue").await.unwrap(),
        CustodyCounts::default()
    );
    assert_eq!(
        blue.store().custody_counts("red").await.unwrap(),
        CustodyCounts::default()
    );
    blue.store().set_capacity("blue", 1).await.unwrap();
    blue.send(&orders, &message).await.unwrap();
    let second = Envelope::encode(&Order(43)).unwrap();
    blue.send(&orders, &second).await.unwrap();
    assert!(matches!(
        blue.poll_into(&orders, "wire-orders", "inbound", now, 8)
            .await,
        Err(Error::Capacity)
    ));
    assert_eq!(
        blue.store().custody_counts("blue").await.unwrap(),
        CustodyCounts::default()
    );
    blue.store().set_capacity("blue", 2).await.unwrap();
    assert_eq!(
        blue.poll_into(&orders, "wire-orders", "inbound", now, 8)
            .await
            .unwrap(),
        2
    );

    for (tenant, expected) in [
        (red, vec![(42, "red".to_owned())]),
        (blue, vec![(42, "blue".to_owned()), (43, "blue".to_owned())]),
    ] {
        let store = tenant.store();
        let mut scope = store.begin().await.unwrap();
        sqlx::query("CREATE TABLE effects (value INTEGER, tenant TEXT)")
            .execute(scope.connection())
            .await
            .unwrap();
        scope.commit(now).await.unwrap();
        let mut worker = Worker::try_new(store.clone(), timeout).unwrap();
        worker
            .handle::<Order, _>("inbound", Codecs::default(), |order, scope| {
                Box::pin(async move {
                    let tenant = scope.tenant().unwrap().to_owned();
                    sqlx::query("INSERT INTO effects VALUES (?, ?)")
                        .bind(order.0)
                        .bind(tenant)
                        .execute(scope.connection())
                        .await
                        .map_err(|_| FailureDisposition::Reject)?;
                    Ok(())
                })
            })
            .unwrap();
        for _ in &expected {
            assert!(worker.run_once().await.unwrap());
        }
        assert!(!worker.run_once().await.unwrap());
        let mut scope = store.begin().await.unwrap();
        let effects: Vec<(i32, String)> =
            sqlx::query_as("SELECT value, tenant FROM effects ORDER BY rowid")
                .fetch_all(scope.connection())
                .await
                .unwrap();
        assert_eq!(effects, expected);
    }
}
