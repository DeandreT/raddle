//! Typed document actions run in the real SQLite worker's borrowed scope.
#![allow(clippy::unwrap_used)]

use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use chrono::Utc;
use raddle::{
    SubscriptionName,
    storage::StorageAction,
    wire::{Codecs, Envelope, WireMessage},
};
use raddle_sqlite::{Delivery, DeliveryKind, Documents, Error, FailureDisposition, Store, Worker};
use serde::{Deserialize, Serialize};
use sqlx::{SqlitePool, sqlite::SqliteConnectOptions};

#[path = "documents/revisions.rs"]
mod revisions;

// The historical document predecessor also predates the saga clock.
const PREDECESSOR_UPGRADES: [i64; 4] = [202612060004, 202612300002, 202612300003, 202612300004];

#[derive(Deserialize, Serialize)]
struct Document {
    reference: String,
    value: u32,
}

#[derive(Deserialize, Serialize)]
struct Change {
    id: String,
    value: u32,
    attempted_tenant: Option<String>,
    fail_after_previous_write: bool,
}

impl WireMessage for Change {
    const NAME: &'static str = "document.adjust";
    const VERSION: u32 = 1;
}

fn document(id: &str, value: u32) -> Document {
    Document {
        reference: id.into(),
        value,
    }
}

#[tokio::test]
async fn worker_loads_once_before_business_in_the_claimed_tenant_and_rolls_back() {
    use std::ops::ControlFlow;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use raddle_sqlite::DocumentLoad;

    // Count actual typed materializations independently of the two callbacks.
    static LOADS: AtomicUsize = AtomicUsize::new(0);
    #[derive(Deserialize, Serialize)]
    #[serde(from = "Document")]
    struct Loaded(Document);
    impl From<Document> for Loaded {
        fn from(doc: Document) -> Self {
            LOADS.fetch_add(1, Ordering::SeqCst);
            Self(doc)
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path().join("worker.db")).await.unwrap();
    store.migrate().await.unwrap();
    let collection = SubscriptionName::try_new("orders").unwrap();
    let docs = Documents::new(collection.clone(), |doc: &Document| &doc.reference);
    let loaded = Arc::new(Documents::new(collection, |doc: &Loaded| &doc.0.reference));
    let mut scope = store.begin().await.unwrap();
    docs.apply(
        &mut scope,
        "north",
        &[StorageAction::Insert(document("shared", 10))],
    )
    .await
    .unwrap();
    docs.apply(
        &mut scope,
        "south",
        &[
            StorageAction::Insert(document("shared", 90)),
            StorageAction::Insert(document("south-only", 91)),
        ],
    )
    .await
    .unwrap();
    scope.commit(Utc::now()).await.unwrap();

    let calls = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
    let mut worker = Worker::try_new(store.clone(), Duration::from_secs(3)).unwrap();
    for (name, load) in [
        ("required", DocumentLoad::Required(loaded.clone())),
        ("optional", DocumentLoad::Optional(loaded.clone())),
    ] {
        let before = calls.clone();
        let business = calls.clone();
        let writer = loaded.clone();
        worker
            .handle_document::<Change, Loaded>(
                name,
                Codecs::default(),
                load,
                |change| &change.id,
                move |change, current| {
                    before[0].fetch_add(1, Ordering::SeqCst);
                    if let Some(doc) = current {
                        assert_eq!(doc.0.value, 10);
                        doc.0.value += 1;
                    } else {
                        assert_eq!(change.id, "south-only");
                    }
                    if change.value == 0 {
                        ControlFlow::Break(())
                    } else {
                        ControlFlow::Continue(())
                    }
                },
                move |change, current, scope| {
                    business[1].fetch_add(1, Ordering::SeqCst);
                    let writer = writer.clone();
                    Box::pin(async move {
                        assert_eq!(scope.tenant(), Some("north"));
                        let Some(mut doc) = current else {
                            assert_eq!(change.id, "south-only");
                            return Ok(());
                        };
                        assert_eq!(doc.0.value, 11);
                        doc.0.value += change.value;
                        writer
                            .apply(scope, "north", &[StorageAction::Store(doc)])
                            .await
                            .unwrap();
                        if change.fail_after_previous_write {
                            return Err(FailureDisposition::Reject);
                        }
                        Ok(())
                    })
                },
            )
            .unwrap();
    }

    for (target, id, value, fail, counts, expected) in [
        ("required", "south-only", 1, false, [0, 0, 0], 10),
        ("optional", "south-only", 1, false, [0, 1, 1], 10),
        ("required", "shared", 0, false, [1, 2, 1], 10),
        ("required", "shared", 7, true, [2, 3, 2], 10),
        ("required", "shared", 9, false, [3, 4, 3], 20),
    ] {
        let request = Change {
            id: id.into(),
            value,
            attempted_tenant: Some("south".into()),
            fail_after_previous_write: fail,
        };
        let mut scope = store.begin().await.unwrap();
        let job = scope
            .stage(
                "api",
                "north",
                &Envelope::encode(&request).unwrap(),
                &[Delivery::new(DeliveryKind::Local, target, Utc::now())],
            )
            .await
            .unwrap()[0];
        scope.commit(Utc::now()).await.unwrap();
        assert!(worker.run_once().await.unwrap());
        assert_eq!(
            store.inspect("north", job).await.unwrap().unwrap().status,
            if fail { "dead" } else { "completed" }
        );
        assert_eq!(
            [
                LOADS.load(Ordering::SeqCst),
                calls[0].load(Ordering::SeqCst),
                calls[1].load(Ordering::SeqCst)
            ],
            counts
        );
        let mut scope = store.begin().await.unwrap();
        assert_eq!(
            docs.require(&mut scope, "north", "shared")
                .await
                .unwrap()
                .value,
            expected
        );
        assert_eq!(
            docs.require(&mut scope, "south", "shared")
                .await
                .unwrap()
                .value,
            90
        );
        scope.rollback().await.unwrap();
    }
    assert!(!worker.run_once().await.unwrap());
    store.close().await;
}

async fn open_predecessor(path: &Path, template: Option<&Path>) -> Store {
    if let Some(template) = template {
        // Only a test-owned copy is upgraded. The example creates the supplied file.
        std::fs::copy(template, path).unwrap();
    } else {
        let pool = SqlitePool::connect_with(
            SqliteConnectOptions::new()
                .filename(path)
                .create_if_missing(true),
        )
        .await
        .unwrap();
        let mut predecessor = sqlx::migrate!();
        predecessor
            .migrations
            .to_mut()
            .retain(|migration| !PREDECESSOR_UPGRADES.contains(&migration.version));
        predecessor.run(&pool).await.unwrap();
        pool.close().await;
    }

    let store = Store::open(path).await.unwrap();
    let mut scope = store.begin().await.unwrap();
    let now = Utc::now();
    let envelope = Envelope::encode(&Change {
        id: "legacy".into(),
        value: 7,
        attempted_tenant: None,
        fail_after_previous_write: false,
    })
    .unwrap();
    scope
        .stage(
            "document-predecessor",
            "legacy",
            &envelope,
            &[Delivery::new(DeliveryKind::Remote, "legacy-receipts", now)],
        )
        .await
        .unwrap();
    scope.commit(now).await.unwrap();
    store
}

async fn journal(store: &Store) -> Vec<(i64, bool, Vec<u8>)> {
    let mut scope = store.begin().await.unwrap();
    let journal =
        sqlx::query_as("SELECT version, success, checksum FROM _sqlx_migrations ORDER BY version")
            .fetch_all(scope.connection())
            .await
            .unwrap();
    scope.rollback().await.unwrap();
    journal
}

async fn predecessor_jobs(store: &Store) -> Vec<(String, String, i64, Vec<u8>)> {
    let mut scope = store.begin().await.unwrap();
    let jobs = sqlx::query_as(
        "SELECT id, status, generation, envelope FROM raddle_jobs
         WHERE source IN ('example.sqlite', 'document-predecessor') ORDER BY id",
    )
    .fetch_all(scope.connection())
    .await
    .unwrap();
    scope.rollback().await.unwrap();
    jobs
}

#[tokio::test]
async fn returned_document_decisions_follow_scope_tenant_and_rollback_across_file_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("documents.db");
    let template = std::env::var_os("RADDLE_SQLITE_DOCUMENTS_PREDECESSOR").map(PathBuf::from);
    let store = open_predecessor(&path, template.as_deref()).await;
    let expected: Vec<_> = sqlx::migrate!()
        .iter()
        .map(|migration| (migration.version, true, migration.checksum.to_vec()))
        .collect();
    let before: Vec<_> = expected
        .iter()
        .filter(|(version, ..)| !PREDECESSOR_UPGRADES.contains(version))
        .cloned()
        .collect();
    assert_eq!(before.len() + PREDECESSOR_UPGRADES.len(), expected.len());
    assert_eq!(journal(&store).await, before);
    let retained = predecessor_jobs(&store).await;
    assert_eq!(retained.len(), 1 + usize::from(template.is_some()));
    store.migrate().await.unwrap();
    assert_eq!(journal(&store).await, expected);
    let docs = Arc::new(Documents::new(
        SubscriptionName::try_new("orders").unwrap(),
        |doc: &Document| &doc.reference,
    ));
    let now = Utc::now();
    let mut scope = store.begin().await.unwrap();
    assert!(
        docs.load(&mut scope, "north", "shared")
            .await
            .unwrap()
            .is_none()
    );
    docs.apply(
        &mut scope,
        "north",
        &[StorageAction::Insert(document("shared", 10))],
    )
    .await
    .unwrap();
    docs.apply(
        &mut scope,
        "south",
        &[StorageAction::Upsert(document("shared", 90))],
    )
    .await
    .unwrap();
    let inputs = [
        Change {
            id: "shared".into(),
            value: 40,
            attempted_tenant: None,
            fail_after_previous_write: false,
        },
        Change {
            id: "shared".into(),
            value: 60,
            attempted_tenant: None,
            fail_after_previous_write: true,
        },
        Change {
            id: "shared".into(),
            value: 100,
            attempted_tenant: Some("south".into()),
            fail_after_previous_write: false,
        },
        Change {
            id: "missing".into(),
            value: 90,
            attempted_tenant: None,
            fail_after_previous_write: false,
        },
    ];
    for request in &inputs {
        scope
            .stage(
                "api",
                "north",
                &Envelope::encode(request).unwrap(),
                &[Delivery::new(DeliveryKind::Local, "adjust", now)],
            )
            .await
            .unwrap();
    }
    scope.commit(now).await.unwrap();
    let mut worker = Worker::try_new(store.clone(), Duration::from_secs(3)).unwrap();
    let implementation = Arc::clone(&docs);
    worker
        .handle::<Change, _>("adjust", Codecs::default(), move |request, scope| {
            let implementation = Arc::clone(&implementation);
            Box::pin(async move {
                let trusted = scope.tenant().ok_or(FailureDisposition::Reject)?.to_owned();
                let tenant = request.attempted_tenant.as_deref().unwrap_or(&trusted);
                let current = implementation
                    .require(scope, tenant, &request.id)
                    .await
                    .map_err(|error| {
                        assert!(matches!(
                            error,
                            Error::MissingDocument | Error::Invalid("invalid document tenant")
                        ));
                        FailureDisposition::Reject
                    })?;
                let output = Envelope::encode(&request).unwrap();
                scope
                    .stage(
                        "document",
                        &trusted,
                        &output,
                        &[Delivery::new(DeliveryKind::Remote, "notices", Utc::now())],
                    )
                    .await
                    .map_err(|_| FailureDisposition::Retry)?;
                let mut actions = vec![
                    StorageAction::Nothing,
                    StorageAction::Update(document(&current.reference, request.value)),
                ];
                if request.fail_after_previous_write {
                    actions.push(StorageAction::Store(document("absent", 0)));
                }
                implementation
                    .apply(scope, &trusted, &actions)
                    .await
                    .map_err(|error| {
                        assert!(matches!(error, Error::MissingDocument));
                        FailureDisposition::Reject
                    })
            })
        })
        .unwrap();
    for _ in &inputs {
        assert!(worker.run_once().await.unwrap());
    }
    assert!(!worker.run_once().await.unwrap());
    store.close().await;
    let reopened = Store::open(&path).await.unwrap();
    assert_eq!(journal(&reopened).await, expected);
    assert_eq!(predecessor_jobs(&reopened).await, retained);
    let mut scope = reopened.begin().await.unwrap();
    if template.is_some() {
        let balance: i64 =
            sqlx::query_scalar("SELECT balance FROM raddle_example_balances WHERE name='account'")
                .fetch_one(scope.connection())
                .await
                .unwrap();
        assert_eq!(balance, 25);
    }
    assert_eq!(
        docs.require(&mut scope, "north", "shared")
            .await
            .unwrap()
            .value,
        40
    );
    assert_eq!(
        docs.require(&mut scope, "south", "shared")
            .await
            .unwrap()
            .value,
        90
    );
    docs.apply(
        &mut scope,
        "south",
        &[StorageAction::Delete(document("shared", 0))],
    )
    .await
    .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    let mut scope = reopened.begin().await.unwrap();
    assert!(
        docs.load(&mut scope, "south", "shared")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        docs.require(&mut scope, "north", "shared")
            .await
            .unwrap()
            .value,
        40
    );
    scope.rollback().await.unwrap();
    assert_eq!(
        reopened
            .claim_for(
                DeliveryKind::Remote,
                "notices",
                9,
                Duration::from_secs(10),
                Utc::now()
            )
            .await
            .unwrap()
            .len(),
        1
    );
    println!(
        "preserved {} installed SQLite SQLx checksums and {} prior job rows; added only {PREDECESSOR_UPGRADES:?}",
        before.len(),
        retained.len()
    );
    reopened.close().await;
}
