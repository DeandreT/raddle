//! Real process exits exercise SQLite rollback and committed WAL recovery.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::{TimeDelta, Utc};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_sqlite::{Delivery, DeliveryKind, LogicalDeduplicationMode, Store, Worker};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
struct Message;
impl WireMessage for Message {
    const NAME: &'static str = "test.process";
    const VERSION: u32 = 1;
}

#[tokio::test]
async fn subprocess_probe() {
    let Ok(path) = std::env::var("RADDLE_SQLITE_CRASH_FILE") else {
        return;
    };
    let store = Store::open(path).await.unwrap();
    let mut scope = store.begin().await.unwrap();
    sqlx::query("INSERT INTO business VALUES(1)")
        .execute(scope.connection())
        .await
        .unwrap();
    scope
        .stage(
            "test",
            "tenant",
            &Envelope::encode(&Message).unwrap(),
            &[Delivery::new(DeliveryKind::Local, "audit", Utc::now())],
        )
        .await
        .unwrap();
    if std::env::var("RADDLE_SQLITE_CRASH_PHASE").as_deref() == Ok("after-commit") {
        scope.commit(Utc::now()).await.unwrap();
        std::process::exit(62);
    }
    std::process::exit(61);
}

#[tokio::test]
async fn process_exit_keeps_only_committed_business_and_message_rows() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("crash.sqlite");
    let store = Store::open(&path).await.unwrap();
    store.migrate().await.unwrap();
    let mut scope = store.begin().await.unwrap();
    sqlx::query("CREATE TABLE business(value INTEGER)")
        .execute(scope.connection())
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    store.close().await;
    for (phase, exit, expected) in [("before-commit", 61, 0i64), ("after-commit", 62, 1)] {
        let result = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "subprocess_probe", "--nocapture"])
            .env("RADDLE_SQLITE_CRASH_FILE", &path)
            .env("RADDLE_SQLITE_CRASH_PHASE", phase)
            .output()
            .unwrap();
        assert_eq!(
            result.status.code(),
            Some(exit),
            "child must reach the injected exit"
        );
        let reopened = Store::open(&path).await.unwrap();
        let mut scope = reopened.begin().await.unwrap();
        for table in ["business", "raddle_jobs"] {
            let count: i64 = sqlx::query_scalar(&format!("SELECT count(*) FROM {table}"))
                .fetch_one(scope.connection())
                .await
                .unwrap();
            assert_eq!(count, expected);
        }
        scope.rollback().await.unwrap();
        reopened.close().await;
    }
}

const KEY: &str = "Invoice|José";
const OWNER: Uuid = Uuid::from_u128(1);
const WINDOW: Duration = Duration::from_secs(60);

fn store_mode(name: &str) -> LogicalDeduplicationMode {
    match name {
        "hash" => LogicalDeduplicationMode::CompareByHash,
        "string" => LogicalDeduplicationMode::CompareByString,
        _ => panic!("unknown fixture mode"),
    }
}

async fn stage(store: &Store, destination: &str, id: Uuid, key: &str) {
    let now = Utc::now();
    let envelope = Envelope::with_identity(id, chrono::DateTime::UNIX_EPOCH, &Message)
        .unwrap()
        .with_header("deduplication-id".into(), key.into())
        .unwrap();
    let mut scope = store.begin().await.unwrap();
    scope
        .stage(
            "source",
            "tenant",
            &envelope,
            &[Delivery::new(DeliveryKind::Local, destination, now)],
        )
        .await
        .unwrap();
    scope.commit(now).await.unwrap();
}

fn worker(store: Store, destination: &str, stop: bool) -> Worker {
    let mut worker = Worker::try_new(store, Duration::from_secs(1)).unwrap();
    worker
        .handle_deduplicated::<Message, _>(
            destination,
            Codecs::default(),
            WINDOW,
            move |_, scope| {
                Box::pin(async move {
                    sqlx::query("INSERT INTO business VALUES(1)")
                        .execute(scope.connection())
                        .await
                        .unwrap();
                    if stop {
                        std::process::exit(63);
                    }
                    Ok(())
                })
            },
        )
        .unwrap();
    worker
}

#[tokio::test]
async fn logical_owner_subprocess() {
    let Ok(path) = std::env::var("RADDLE_SQLITE_LOGICAL_CRASH_FILE") else {
        return;
    };
    let mode = store_mode(&std::env::var("RADDLE_SQLITE_LOGICAL_CRASH_MODE").unwrap());
    let store = Store::open(path)
        .await
        .unwrap()
        .with_logical_deduplication_mode(mode);
    // Separate admission commit; the ordinary worker must adopt it before
    // entering the handler. The injected exit leaves only this durable claim.
    assert!(
        store
            .reserve_logical_claim(KEY, OWNER, Utc::now() + TimeDelta::seconds(30))
            .await
            .unwrap()
    );
    worker(store, "owner", true).run_once().await.unwrap();
    panic!("owner did not reach the registered handler");
}

async fn effects(store: &Store) -> i64 {
    let mut scope = store.begin().await.unwrap();
    let count = sqlx::query_scalar("SELECT count(*) FROM business")
        .fetch_one(scope.connection())
        .await
        .unwrap();
    scope.rollback().await.unwrap();
    count
}

#[tokio::test]
async fn live_workers_recover_only_the_abandoned_envelope_in_both_modes() {
    for name in ["hash", "string"] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("logical-crash.sqlite");
        let mode = store_mode(name);
        let before = Store::open(&path)
            .await
            .unwrap()
            .with_logical_deduplication_mode(mode);
        before.migrate().await.unwrap();
        before.enable_logical_deduplication().await.unwrap();
        assert!(
            before
                .reserve_logical_claim("legacy", OWNER, Utc::now() + TimeDelta::minutes(5))
                .await
                .unwrap()
        );
        before.enable_logical_claim_recovery().await.unwrap();
        let mut scope = before.begin().await.unwrap();
        sqlx::query("CREATE TABLE business(value INTEGER NOT NULL)")
            .execute(scope.connection())
            .await
            .unwrap();
        scope.commit(Utc::now()).await.unwrap();
        stage(&before, "owner", OWNER, KEY).await;
        before.close().await;

        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "logical_owner_subprocess", "--nocapture"])
            .env("RADDLE_SQLITE_LOGICAL_CRASH_FILE", &path)
            .env("RADDLE_SQLITE_LOGICAL_CRASH_MODE", name)
            .output()
            .unwrap();
        assert_eq!(
            child.status.code(),
            Some(63),
            "{}",
            String::from_utf8_lossy(&child.stderr)
        );

        let reopened = Store::open(&path)
            .await
            .unwrap()
            .with_logical_deduplication_mode(mode);
        assert_eq!(effects(&reopened).await, 0);
        assert!(reopened.logical_claim_exists(KEY).await.unwrap());
        stage(&reopened, "duplicates", Uuid::from_u128(2), KEY).await;
        stage(&reopened, "duplicates", Uuid::from_u128(3), "legacy").await;
        let duplicate = worker(reopened.clone(), "duplicates", false);
        assert!(duplicate.run_once().await.unwrap());
        assert!(duplicate.run_once().await.unwrap());
        assert!(!duplicate.run_once().await.unwrap());
        assert_eq!(effects(&reopened).await, 0);

        let retry = worker(reopened.clone(), "owner", false);
        tokio::time::timeout(Duration::from_secs(15), async {
            while !retry.run_once().await.unwrap() {
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(effects(&reopened).await, 1);

        // A physically separate destination can admit the same envelope ID;
        // the committed logical key must still suppress its business writes.
        stage(&reopened, "duplicates", OWNER, KEY).await;
        assert!(duplicate.run_once().await.unwrap());
        assert_eq!(effects(&reopened).await, 1);
        assert!(!retry.run_once().await.unwrap());
        println!(
            "{name}: owner exited after uncommitted effect; different and legacy claims refused; physical redelivery committed once"
        );
    }
}
