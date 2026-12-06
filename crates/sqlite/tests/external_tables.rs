//! Same-file transfer and handler replay from actual SQLite external tables.
#![allow(clippy::unwrap_used)]

#[cfg(feature = "host")]
#[path = "external_tables/hosted.rs"]
mod hosted;

use std::time::Duration;

use chrono::{TimeDelta, Utc};
use raddle::wire::{Codecs, WireMessage};
use raddle_sqlite::{
    Delivery, DeliveryKind, FailureDisposition, Store, Worker,
    external_tables::{Listener, Table},
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Deserialize, Serialize)]
struct Payment(u32);
impl WireMessage for Payment {
    const NAME: &'static str = "import.payment";
    const VERSION: u32 = 1;
}

#[derive(Deserialize, Serialize)]
struct Stock(u32);
impl WireMessage for Stock {
    const NAME: &'static str = "import.stock";
    const VERSION: u32 = 1;
}

fn worker(store: Store, refuse_stock: bool) -> Worker {
    let mut worker = Worker::try_new(store, Duration::from_secs(4)).unwrap();
    worker
        .handle::<Payment, _>("received", Codecs::default(), |payment, scope| {
            Box::pin(async move {
                let message = scope.envelope().unwrap().unwrap();
                assert_eq!(scope.tenant(), Some("north"));
                sqlx::query("INSERT INTO effects VALUES(?, 'payment', ?)")
                    .bind(message.id().to_string())
                    .bind(i64::from(payment.0))
                    .execute(scope.connection())
                    .await
                    .unwrap();
                Ok(())
            })
        })
        .unwrap();
    worker
        .handle::<Stock, _>("received", Codecs::default(), move |stock, scope| {
            Box::pin(async move {
                let message = scope.envelope().unwrap().unwrap();
                sqlx::query("INSERT INTO effects VALUES(?, 'stock', ?)")
                    .bind(message.id().to_string())
                    .bind(i64::from(stock.0))
                    .execute(scope.connection())
                    .await
                    .unwrap();
                if refuse_stock {
                    return Err(FailureDisposition::Reject);
                }
                Ok(())
            })
        })
        .unwrap();
    worker
}

#[tokio::test]
async fn external_sources_transfer_atomically_and_handler_failure_replays_through_inbox() {
    let directory = tempfile::tempdir().unwrap();
    let store = Store::open(directory.path().join("imports.db"))
        .await
        .unwrap();
    store.migrate().await.unwrap();
    let now = Utc::now() - TimeDelta::seconds(1);
    let delivery = Delivery::new(DeliveryKind::Local, "received", now);
    let mut defaults = Listener::new(
        store.clone(),
        "north",
        "plain",
        Table {
            name: "ext_plain".into(),
            id: "id".into(),
            body: "body".into(),
            timestamp: "timestamp".into(),
            alias: None,
        },
        delivery.clone(),
    )
    .unwrap();
    defaults.set_default::<Payment>();
    defaults.provision_source().await.unwrap();
    let mut custom = Listener::new(
        store.clone(),
        "north",
        "custom",
        Table {
            name: "ext_custom".into(),
            id: "pk".into(),
            body: "message_body".into(),
            timestamp: "added".into(),
            alias: Some("message_kind".into()),
        },
        delivery,
    )
    .unwrap();
    custom.set_default::<Payment>();
    custom.register::<Stock>("stock").unwrap();
    assert!(custom.register::<Stock>("stock").is_err());
    custom.provision_source().await.unwrap();
    custom.provision_source().await.unwrap();

    let plain = Uuid::from_u128(1);
    let bad_alias = Uuid::from_u128(2);
    let stock = Uuid::from_u128(3);
    let payment = Uuid::from_u128(4);
    let mut setup = store.begin().await.unwrap();
    sqlx::query("CREATE TABLE effects(id TEXT PRIMARY KEY, kind TEXT NOT NULL, amount INTEGER)")
        .execute(setup.connection())
        .await
        .unwrap();
    sqlx::query("CREATE TRIGGER refuse_transfer BEFORE DELETE ON ext_plain BEGIN SELECT RAISE(ABORT, 'transfer refused'); END")
        .execute(setup.connection()).await.unwrap();
    sqlx::query("INSERT INTO ext_plain VALUES(?, '10', ?)")
        .bind(plain.to_string())
        .bind(now.to_rfc3339())
        .execute(setup.connection())
        .await
        .unwrap();
    for (id, body, alias) in [
        (bad_alias, "80", Some("Unknown")),
        (stock, "25", Some("stock")),
        (payment, "15", None),
    ] {
        sqlx::query("INSERT INTO ext_custom VALUES(?,?,?,?)")
            .bind(id.to_string())
            .bind(body)
            .bind(now.to_rfc3339())
            .bind(alias)
            .execute(setup.connection())
            .await
            .unwrap();
    }
    setup.commit(Utc::now()).await.unwrap();
    assert!(defaults.poll_once(None, 8).await.is_err());
    let mut check = store.begin().await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM ext_plain")
            .fetch_one(check.connection())
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_jobs")
            .fetch_one(check.connection())
            .await
            .unwrap(),
        0
    );
    sqlx::query("DROP TRIGGER refuse_transfer")
        .execute(check.connection())
        .await
        .unwrap();
    check.commit(Utc::now()).await.unwrap();

    assert_eq!(defaults.poll_once(None, 8).await.unwrap().transferred, 1);
    let first = custom.poll_once(None, 1).await.unwrap();
    assert_eq!((first.transferred, first.retained), (0, 1));
    let second = custom
        .poll_once(first.next_after.as_deref(), 8)
        .await
        .unwrap();
    assert_eq!((second.transferred, second.retained), (2, 0));
    let stock_job = second.jobs[0];
    let rejecting = worker(store.clone(), true);
    for _ in 0..3 {
        assert!(rejecting.run_once().await.unwrap());
    }
    assert!(!rejecting.run_once().await.unwrap());
    assert_eq!(
        store
            .inspect("north", stock_job)
            .await
            .unwrap()
            .unwrap()
            .status,
        "dead"
    );
    assert!(
        store
            .replay(
                "north",
                stock_job,
                "operator",
                "handler repaired",
                Utc::now()
            )
            .await
            .unwrap()
    );
    let accepting = worker(store.clone(), false);
    assert!(accepting.run_once().await.unwrap());
    assert!(!accepting.run_once().await.unwrap());

    let mut verify = store.begin().await.unwrap();
    let results: Vec<(String, String, i64)> =
        sqlx::query_as("SELECT id,kind,amount FROM effects ORDER BY id")
            .fetch_all(verify.connection())
            .await
            .unwrap();
    assert_eq!(
        results,
        [
            (plain.to_string(), "payment".into(), 10),
            (stock.to_string(), "stock".into(), 25),
            (payment.to_string(), "payment".into(), 15)
        ]
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM ext_plain")
            .fetch_one(verify.connection())
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT pk FROM ext_custom")
            .fetch_one(verify.connection())
            .await
            .unwrap(),
        bad_alias.to_string()
    );
    verify.rollback().await.unwrap();
    store.close().await;
}
