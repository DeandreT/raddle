use std::{sync::Arc, time::Duration};

use chrono::{TimeDelta, Utc};
use raddle_host::{Host, RestartPolicy};
use raddle_sqlite::{
    Delivery, DeliveryKind, Store,
    external_tables::{Listener, Table},
};
use sqlx::{SqlitePool, sqlite::SqliteConnectOptions};
use uuid::Uuid;

use super::{Payment, Stock, worker};

const WAIT: Duration = Duration::from_secs(15);
const INTERVAL: Duration = Duration::from_millis(10);

fn configured(store: Store, table: &str) -> Listener {
    let mut listener = Listener::new(
        store,
        "north",
        "vendor",
        Table {
            name: table.into(),
            id: "pk".into(),
            body: "message_body".into(),
            timestamp: "added".into(),
            alias: Some("message_kind".into()),
        },
        Delivery::new(DeliveryKind::Local, "received", Utc::now()),
    )
    .unwrap();
    listener.set_default::<Payment>();
    listener.register::<Stock>("stock").unwrap();
    listener
}

fn host(listener: Listener) -> Host {
    let mut host = Host::new(WAIT).unwrap();
    let listener = Arc::new(listener);
    host.service("external-source", RestartPolicy::NEVER, move |context| {
        let listener = listener.clone();
        async move { listener.run_hosted(INTERVAL, 1, context).await }
    })
    .unwrap();
    host
}

#[tokio::test]
async fn vendor_null_timestamp_and_non_utf8_alias_do_not_abort_healthy_transfer() {
    let directory = tempfile::tempdir().unwrap();
    let store = Store::open(directory.path().join("vendor.db"))
        .await
        .unwrap();
    store.migrate().await.unwrap();
    let mut setup = store.begin().await.unwrap();
    sqlx::raw_sql(
        "CREATE TABLE vendor_owned (
             pk TEXT PRIMARY KEY NOT NULL, message_body TEXT NOT NULL,
             added TEXT, message_kind TEXT
         );
         INSERT INTO vendor_owned VALUES
             ('00000000-0000-0000-0000-000000000001', '1', NULL, NULL),
             ('00000000-0000-0000-0000-000000000002', '2', '2026-01-01T00:00:00Z', X'FF'),
             ('00000000-0000-0000-0000-000000000003', '3', '2026-01-01T00:00:00Z', 'stock');",
    )
    .execute(setup.connection())
    .await
    .unwrap();
    setup.commit(Utc::now()).await.unwrap();

    let report = configured(store.clone(), "vendor_owned")
        .poll_once(None, 3)
        .await
        .unwrap();
    assert_eq!(report.transferred, 1);
    assert_eq!(report.retained, 2);
    let mut check = store.begin().await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM vendor_owned")
            .fetch_one(check.connection())
            .await
            .unwrap(),
        2
    );
}

#[tokio::test]
async fn independent_host_pollers_preserve_external_ownership_and_recover_atomic_transfer() {
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("vendor.db");
    let store = Store::open(&file).await.unwrap();
    store.migrate().await.unwrap();
    let peer = Store::open(&file).await.unwrap();
    let observer = SqlitePool::connect_with(SqliteConnectOptions::new().filename(&file))
        .await
        .unwrap();
    let inbox_count = "SELECT count(*) FROM raddle_jobs WHERE tenant='north'";
    let now = Utc::now() - TimeDelta::seconds(1);
    let bad = Uuid::from_u128(1);
    let default = Uuid::from_u128(2);
    let custom = Uuid::from_u128(3);
    let mut setup = store.begin().await.unwrap();
    sqlx::raw_sql(
        "CREATE TABLE vendor_owned (
            pk TEXT PRIMARY KEY NOT NULL, message_body TEXT NOT NULL,
            added TEXT NOT NULL, message_kind TEXT, vendor_note TEXT DEFAULT 'retained');
         CREATE TABLE effects(id TEXT PRIMARY KEY, kind TEXT NOT NULL, amount INTEGER);
         CREATE TRIGGER refuse_transfer BEFORE DELETE ON vendor_owned
             BEGIN SELECT RAISE(ABORT, 'fixture refuses delete'); END;",
    )
    .execute(setup.connection())
    .await
    .unwrap();
    for (id, body, alias) in [
        (bad, "malformed", Some("unknown")),
        (default, "2", None),
        (custom, "3", Some("stock")),
    ] {
        sqlx::query("INSERT INTO vendor_owned(pk,message_body,added,message_kind) VALUES(?,?,?,?)")
            .bind(id.to_string())
            .bind(body)
            .bind(now.to_rfc3339())
            .bind(alias)
            .execute(setup.connection())
            .await
            .unwrap();
    }
    let schema = "SELECT sql FROM sqlite_schema WHERE name='vendor_owned'";
    let before: String = sqlx::query_scalar(schema)
        .fetch_one(setup.connection())
        .await
        .unwrap();
    setup.commit(Utc::now()).await.unwrap();

    let refusing = host(configured(store.clone(), "vendor_owned"));
    assert!(
        tokio::time::timeout(WAIT, refusing.run())
            .await
            .unwrap()
            .is_err()
    );
    let mut check = store.begin().await.unwrap();
    let source_count = "SELECT count(*) FROM vendor_owned";
    assert_eq!(
        sqlx::query_scalar::<_, i64>(source_count)
            .fetch_one(check.connection())
            .await
            .unwrap(),
        3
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

    let first = host(configured(store.clone(), "vendor_owned"));
    let second = host(configured(peer, "vendor_owned"));
    let first_handle = first.handle();
    let second_handle = second.handle();
    let first_run = tokio::spawn(first.run());
    let second_run = tokio::spawn(second.run());
    tokio::time::timeout(WAIT, async {
        while !(first_handle.snapshot().ready
            && second_handle.snapshot().ready
            && sqlx::query_scalar::<_, i64>(inbox_count)
                .fetch_one(&observer)
                .await
                .unwrap()
                == 2)
        {
            tokio::time::sleep(INTERVAL).await;
        }
    })
    .await
    .unwrap();
    first_handle.shutdown();
    tokio::time::timeout(WAIT, first_run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let mut repair = store.begin().await.unwrap();
    let after: String = sqlx::query_scalar(schema)
        .fetch_one(repair.connection())
        .await
        .unwrap();
    assert_eq!(after, before);
    let retained: String = sqlx::query_scalar("SELECT pk FROM vendor_owned")
        .fetch_one(repair.connection())
        .await
        .unwrap();
    assert_eq!(retained, bad.to_string());
    sqlx::query("UPDATE vendor_owned SET message_body='1',message_kind=NULL WHERE pk=?")
        .bind(retained)
        .execute(repair.connection())
        .await
        .unwrap();
    repair.commit(Utc::now()).await.unwrap();
    tokio::time::timeout(WAIT, async {
        while sqlx::query_scalar::<_, i64>(inbox_count)
            .fetch_one(&observer)
            .await
            .unwrap()
            != 3
        {
            tokio::time::sleep(INTERVAL).await;
        }
    })
    .await
    .unwrap();
    second_handle.shutdown();
    tokio::time::timeout(WAIT, second_run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    let handler = worker(store.clone(), false);
    for _ in 0..3 {
        assert!(handler.run_once().await.unwrap());
    }
    assert!(!handler.run_once().await.unwrap());
    let absent = host(configured(store.clone(), "missing_vendor_table"));
    assert!(
        tokio::time::timeout(WAIT, absent.run())
            .await
            .unwrap()
            .is_err()
    );
    let mut check = store.begin().await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>(source_count)
            .fetch_one(check.connection())
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_as::<_, (String, i64)>("SELECT kind,amount FROM effects ORDER BY amount")
            .fetch_all(check.connection())
            .await
            .unwrap(),
        [
            ("payment".into(), 1),
            ("payment".into(), 2),
            ("stock".into(), 3)
        ]
    );
    assert!(
        !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='missing_vendor_table')"
        )
        .fetch_one(check.connection())
        .await
        .unwrap()
    );
}
