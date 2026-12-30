//! Registered handlers finish reservations inside the ordinary inbox transaction.
#![allow(clippy::unwrap_used)]

use std::{path::Path, time::Duration};

use chrono::{TimeDelta, Utc};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_sqlite::{
    Delivery, DeliveryKind, FailureDisposition, LogicalDeduplication,
    LogicalDeduplicationMode as Mode, Store, Worker,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const KEY: &str = "invoice-José";
const MODES: [Mode; 2] = [Mode::CompareByHash, Mode::CompareByString];
const WINDOW: Duration = Duration::from_secs(300);

#[derive(Serialize, Deserialize)]
struct Invoice;

impl WireMessage for Invoice {
    const NAME: &'static str = "test.logical-adoption";
    const VERSION: u32 = 1;
}

fn message(key: &str) -> Envelope {
    Envelope::encode(&Invoice)
        .unwrap()
        .with_header("deduplication-id".into(), key.into())
        .unwrap()
}

async fn open(path: &Path, mode: Mode) -> Store {
    Store::open(path)
        .await
        .unwrap()
        .with_logical_deduplication_mode(mode)
}

async fn setup(path: &Path, mode: Mode) -> Store {
    let store = open(path, mode).await;
    store.migrate().await.unwrap();
    store.enable_logical_deduplication().await.unwrap();
    let mut tx = store.begin().await.unwrap();
    sqlx::query("CREATE TABLE effects (envelope TEXT NOT NULL)")
        .execute(tx.connection())
        .await
        .unwrap();
    tx.commit(Utc::now()).await.unwrap();
    store
}

async fn stage(store: &Store, route: &str, envelope: &Envelope) -> Uuid {
    let mut tx = store.begin().await.unwrap();
    let now = Utc::now();
    let jobs = tx
        .stage(
            "source",
            "tenant",
            envelope,
            &[Delivery::new(DeliveryKind::Local, route, now)],
        )
        .await
        .unwrap();
    tx.commit(now).await.unwrap();
    jobs[0]
}

async fn effects(store: &Store) -> Vec<String> {
    let mut tx = store.begin().await.unwrap();
    let rows = sqlx::query_scalar("SELECT envelope FROM effects ORDER BY rowid")
        .fetch_all(tx.connection())
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    rows
}

#[derive(Clone, Copy)]
enum Outcome {
    Commit,
    Reject,
    Exit,
}

fn worker(
    store: &Store,
    route: &str,
    logical: impl Into<LogicalDeduplication>,
    outcome: Outcome,
) -> Worker {
    let mut worker = Worker::try_new(store.clone(), Duration::from_secs(2)).unwrap();
    worker
        .handle_deduplicated::<Invoice, _>(route, Codecs::default(), logical, move |_, scope| {
            Box::pin(async move {
                let id = scope.envelope().unwrap().unwrap().id();
                sqlx::query("INSERT INTO effects VALUES (?)")
                    .bind(id.to_string())
                    .execute(scope.connection())
                    .await
                    .unwrap();
                match outcome {
                    Outcome::Commit => Ok(()),
                    Outcome::Reject => Err(FailureDisposition::Reject),
                    Outcome::Exit => std::process::exit(71),
                }
            })
        })
        .unwrap();
    worker
}

async fn retained_claim(store: &Store, mode: Mode) -> (Option<Vec<u8>>, i64) {
    let mut tx = store.begin().await.unwrap();
    let sql = if mode == Mode::CompareByHash {
        "SELECT envelope_id,expires_at FROM raddle_logical_deduplication_hashed"
    } else {
        "SELECT envelope_id,expires_at FROM raddle_logical_deduplication"
    };
    let row = sqlx::query_as(sql)
        .fetch_one(tx.connection())
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    row
}

#[tokio::test]
async fn retained_expired_reservation_allows_only_its_original_to_finish() {
    for mode in MODES {
        let dir = tempfile::tempdir().unwrap();
        let store = setup(&dir.path().join("retained.sqlite"), mode).await;
        store.enable_logical_claim_recovery().await.unwrap();
        let original = message(KEY);
        let rival = message(KEY);
        let past = Utc::now() - TimeDelta::hours(1);
        assert!(
            store
                .reserve_logical_claim(KEY, original.id(), past)
                .await
                .unwrap()
        );
        assert!(
            !store
                .reserve_logical_claim(KEY, rival.id(), past)
                .await
                .unwrap()
        );
        let run = worker(&store, "invoices", WINDOW, Outcome::Commit);
        let refused = stage(&store, "invoices", &rival).await;
        assert!(run.run_once().await.unwrap());
        assert_eq!(
            store
                .inspect("tenant", refused)
                .await
                .unwrap()
                .unwrap()
                .status,
            "completed"
        );
        assert!(effects(&store).await.is_empty());
        assert_eq!(
            retained_claim(&store, mode).await,
            (
                Some(original.id().as_bytes().to_vec()),
                past.timestamp_micros()
            )
        );

        let first = stage(&store, "invoices", &original).await;
        let before = Utc::now();
        assert!(run.run_once().await.unwrap());
        assert_eq!(effects(&store).await, [original.id().to_string()]);
        let (owner, expiry) = retained_claim(&store, mode).await;
        assert_eq!(owner, None);
        assert!(expiry >= (before + WINDOW).timestamp_micros());
        assert_eq!(
            store
                .delete_expired_logical_claims(Utc::now(), 1)
                .await
                .unwrap(),
            0
        );

        // A separate physical job reaches the logical check with the same UUID.
        let repeat = stage(&store, "again", &original).await;
        assert_ne!(repeat, first);
        assert!(
            worker(&store, "again", WINDOW, Outcome::Commit)
                .run_once()
                .await
                .unwrap()
        );
        assert_eq!(
            store
                .inspect("tenant", repeat)
                .await
                .unwrap()
                .unwrap()
                .status,
            "completed"
        );
        assert_eq!(effects(&store).await, [original.id().to_string()]);
        assert!(
            !store
                .release_logical_claim(KEY, Some(original.id()))
                .await
                .unwrap()
        );
        assert_eq!(
            store
                .delete_expired_logical_claims(
                    chrono::DateTime::from_timestamp_micros(expiry).unwrap(),
                    1
                )
                .await
                .unwrap(),
            1
        );
        assert!(
            store
                .reserve_logical_claim(KEY, rival.id(), past)
                .await
                .unwrap()
        );
        assert!(
            store
                .release_logical_claim(KEY, Some(rival.id()))
                .await
                .unwrap()
        );
        assert!(!store.logical_claim_exists(KEY).await.unwrap());
        store.close().await;
    }
}

#[tokio::test]
#[ignore = "child of restarted_worker_finishes_only_the_original_reservation"]
async fn exit_inside_adoption() {
    let mode = match std::env::var("RADDLE_ADOPTION_MODE").unwrap().as_str() {
        "hash" => Mode::CompareByHash,
        "string" => Mode::CompareByString,
        _ => panic!("unexpected fixture mode"),
    };
    let store = open(Path::new("worker.sqlite"), mode).await;
    worker(&store, "original", WINDOW, Outcome::Exit)
        .run_once()
        .await
        .unwrap();
    panic!("handler never entered");
}

#[tokio::test]
async fn restarted_worker_finishes_only_the_original_reservation() {
    for mode in MODES {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("worker.sqlite");
        let store = setup(&path, mode).await;
        let legacy = message("legacy");
        let original = message(KEY);
        let end = Utc::now() + TimeDelta::hours(1);
        assert!(
            store
                .reserve_logical_claim("legacy", legacy.id(), end)
                .await
                .unwrap()
        );
        store.enable_logical_claim_recovery().await.unwrap();
        assert!(
            store
                .reserve_logical_claim(KEY, original.id(), end)
                .await
                .unwrap()
        );
        let job = stage(&store, "original", &original).await;
        store.close().await;

        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .current_dir(dir.path())
            .args([
                "--exact",
                "exit_inside_adoption",
                "--ignored",
                "--nocapture",
            ])
            .env(
                "RADDLE_ADOPTION_MODE",
                if mode == Mode::CompareByHash {
                    "hash"
                } else {
                    "string"
                },
            )
            .output()
            .unwrap();
        assert_eq!(child.status.code(), Some(71), "{child:?}");
        let store = open(&path, mode).await;
        let interrupted = store.inspect("tenant", job).await.unwrap().unwrap();
        assert_eq!(
            (interrupted.status.as_str(), interrupted.attempts),
            ("active", 1)
        );
        assert!(store.logical_claim_exists(KEY).await.unwrap());
        let duplicates = worker(&store, "duplicates", WINDOW, Outcome::Commit);
        for envelope in [message(KEY), legacy] {
            let id = stage(&store, "duplicates", &envelope).await;
            assert!(duplicates.run_once().await.unwrap());
            assert_eq!(
                store.inspect("tenant", id).await.unwrap().unwrap().status,
                "completed"
            );
        }
        assert!(effects(&store).await.is_empty());

        // Recover the existing job after the physical lease lapses naturally.
        let retry = worker(&store, "original", WINDOW, Outcome::Commit);
        tokio::time::timeout(Duration::from_secs(20), async {
            while !retry.run_once().await.unwrap() {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .unwrap();
        let completed = store.inspect("tenant", job).await.unwrap().unwrap();
        assert_eq!(
            (completed.status.as_str(), completed.attempts),
            ("completed", 2)
        );
        assert_eq!(effects(&store).await, [original.id().to_string()]);
        assert!(
            !store
                .reserve_logical_claim(KEY, original.id(), end)
                .await
                .unwrap()
        );
        assert!(
            !store
                .release_logical_claim(KEY, Some(original.id()))
                .await
                .unwrap()
        );
        assert_eq!(
            store
                .delete_expired_logical_claims(end - TimeDelta::minutes(1), 10)
                .await
                .unwrap(),
            0
        );
        let duplicate = stage(&store, "duplicates", &original).await;
        assert_ne!(duplicate, job);
        assert!(duplicates.run_once().await.unwrap());
        assert_eq!(effects(&store).await, [original.id().to_string()]);
        store.close().await;
    }
}

#[tokio::test]
async fn rejected_owner_rolls_back_then_replays_without_consuming_chain_claims() {
    for mode in MODES {
        let dir = tempfile::tempdir().unwrap();
        let store = setup(&dir.path().join("replay.sqlite"), mode).await;
        store.enable_logical_claim_recovery().await.unwrap();
        let original = message(KEY);
        let end = Utc::now() + TimeDelta::hours(1);
        assert!(
            store
                .reserve_logical_claim(KEY, original.id(), end)
                .await
                .unwrap()
        );
        let job = stage(&store, "original", &original).await;
        assert!(
            worker(&store, "original", WINDOW, Outcome::Reject)
                .run_once()
                .await
                .unwrap()
        );
        assert!(effects(&store).await.is_empty());
        assert_eq!(
            store.inspect("tenant", job).await.unwrap().unwrap().status,
            "dead"
        );
        assert!(
            !store
                .reserve_logical_claim(KEY, Uuid::new_v4(), end)
                .await
                .unwrap()
        );
        assert!(
            store
                .reserve_logical_claim(KEY, original.id(), end)
                .await
                .unwrap()
        );

        let chain = worker(
            &store,
            "audit",
            LogicalDeduplication::for_chain(WINDOW),
            Outcome::Commit,
        );
        for input in [&original, &message(KEY)] {
            stage(&store, "audit", input).await;
            assert!(chain.run_once().await.unwrap());
        }
        assert_eq!(effects(&store).await, [original.id().to_string()]);
        assert!(
            store
                .reserve_logical_claim(KEY, original.id(), end)
                .await
                .unwrap()
        );
        assert!(
            store
                .replay("tenant", job, "operator", "retry original", Utc::now())
                .await
                .unwrap()
        );
        assert!(
            worker(&store, "original", WINDOW, Outcome::Commit)
                .run_once()
                .await
                .unwrap()
        );
        assert_eq!(
            store.inspect("tenant", job).await.unwrap().unwrap().status,
            "completed"
        );
        assert_eq!(
            store
                .dead_letter_replay_history("tenant", job, 1)
                .await
                .unwrap()
                .len(),
            1
        );
        assert_eq!(effects(&store).await, vec![original.id().to_string(); 2]);
        assert!(
            !store
                .release_logical_claim(KEY, Some(original.id()))
                .await
                .unwrap()
        );
        store.close().await;
    }
}
