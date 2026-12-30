//! Typed SQLite sender to the ordinary registered deduplicating worker.
#![allow(clippy::unwrap_used)]

use std::{collections::HashSet, time::Duration};

use chrono::Utc;
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_sqlite::{LocalSender, Store, Worker};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const TENANT: &str = "authorized-tenant";
const ROUTE: &str = "book-occurrence";
const ID_HEADER: &str = "deduplication-id";

#[derive(Deserialize, Serialize)]
struct BookOccurrence {
    occurrence: Option<String>,
    fallback: Option<String>,
    note: String,
    tenant_hint: String,
}

impl WireMessage for BookOccurrence {
    const NAME: &'static str = "test.book-occurrence";
    const VERSION: u32 = 1;
}

async fn admitted(store: &Store, job: Uuid, expected_id: Option<&str>) -> Uuid {
    assert_eq!(
        store.inspect(TENANT, job).await.unwrap().unwrap().status,
        "ready"
    );
    let mut scope = store.begin().await.unwrap();
    let (tenant, bytes): (String, Vec<u8>) =
        sqlx::query_as("SELECT tenant,envelope FROM raddle_jobs WHERE id=?")
            .bind(job.to_string())
            .fetch_one(scope.connection())
            .await
            .unwrap();
    scope.rollback().await.unwrap();
    assert_eq!(tenant, TENANT);
    let envelope = Envelope::from_slice(&bytes, Default::default()).unwrap();
    assert_eq!(
        envelope.headers().get(ID_HEADER).map(String::as_str),
        expected_id
    );
    envelope.id()
}

#[tokio::test]
async fn registered_sender_derives_overrides_and_preserves_logical_ids() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("producer.sqlite");
    let store = Store::open(&path).await.unwrap();
    store.migrate().await.unwrap();
    store.enable_logical_deduplication().await.unwrap();
    let mut setup = store.begin().await.unwrap();
    sqlx::query("CREATE TABLE booked (note TEXT, tenant TEXT, message_id TEXT)")
        .execute(setup.connection())
        .await
        .unwrap();
    setup.commit(Utc::now()).await.unwrap();

    let sender = LocalSender::<BookOccurrence>::new(store.clone(), "fixture", TENANT, ROUTE)
        .unwrap()
        .deduplicate_by(|message| message.occurrence.clone())
        .deduplicate_by(|message| message.fallback.clone());
    let mut first_job_by_key = HashSet::new();
    let mut physical_ids = HashSet::new();
    let mut job_ids = HashSet::new();
    let mut jobs = Vec::new();
    let mut expected_effects = Vec::new();
    for (occurrence, fallback, explicit, note, logical_id) in [
        (
            Some("day-1"),
            Some("unused-a"),
            None,
            "first",
            Some("day-1"),
        ),
        (
            Some("day-1"),
            Some("unused-b"),
            None,
            "same day",
            Some("day-1"),
        ),
        (
            Some(""),
            Some("day-2"),
            Some(""),
            "empty falls through",
            Some("day-2"),
        ),
        (
            Some("raw-a"),
            None,
            Some("manual"),
            "manual first",
            Some("manual"),
        ),
        (
            Some("raw-b"),
            None,
            Some("manual"),
            "manual repeat",
            Some("manual"),
        ),
        (
            Some("raw-a"),
            None,
            None,
            "derived still free",
            Some("raw-a"),
        ),
        (None, None, None, "missing required ID", None),
    ] {
        let message = BookOccurrence {
            occurrence: occurrence.map(str::to_owned),
            fallback: fallback.map(str::to_owned),
            note: note.to_owned(),
            tenant_hint: "not-custody".into(),
        };
        let job = match explicit {
            Some(id) => sender
                .send_with_deduplication_id(&message, id)
                .await
                .unwrap(),
            None => sender.send(&message).await.unwrap(),
        };
        assert!(job_ids.insert(job));
        let message_id = admitted(&store, job, logical_id).await;
        assert!(physical_ids.insert(message_id));
        if logical_id.is_some_and(|id| first_job_by_key.insert(id)) {
            expected_effects.push((note.to_owned(), TENANT.to_owned(), message_id.to_string()));
        }
        jobs.push((
            job,
            if logical_id.is_some() {
                "completed"
            } else {
                "dead"
            },
        ));
    }
    drop(sender);
    store.close().await;

    let reopened = Store::open(&path).await.unwrap();
    let mut worker = Worker::try_new(reopened.clone(), Duration::from_secs(20)).unwrap();
    worker
        .handle_deduplicated::<BookOccurrence, _>(
            ROUTE,
            Codecs::default(),
            Duration::from_secs(3600),
            |message, scope| {
                Box::pin(async move {
                    let tenant = scope.tenant().unwrap().to_owned();
                    let message_id = scope.envelope().unwrap().unwrap().id().to_string();
                    sqlx::query("INSERT INTO booked VALUES (?,?,?)")
                        .bind(message.note)
                        .bind(tenant)
                        .bind(message_id)
                        .execute(scope.connection())
                        .await
                        .unwrap();
                    Ok(())
                })
            },
        )
        .unwrap();
    for _ in &jobs {
        assert!(worker.run_once().await.unwrap());
    }
    assert!(!worker.run_once().await.unwrap());
    for (job, expected) in jobs {
        assert_eq!(
            reopened.inspect(TENANT, job).await.unwrap().unwrap().status,
            expected
        );
    }
    let mut inspection = reopened.begin().await.unwrap();
    let mut effects: Vec<(String, String, String)> =
        sqlx::query_as("SELECT note,tenant,message_id FROM booked")
            .fetch_all(inspection.connection())
            .await
            .unwrap();
    effects.sort_unstable();
    expected_effects.sort_unstable();
    assert_eq!(effects, expected_effects);
    inspection.rollback().await.unwrap();
    reopened.close().await;
    directory.close().unwrap();
}
