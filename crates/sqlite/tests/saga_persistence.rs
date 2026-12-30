//! Handler-facing saga state against a real, reopened SQLite file.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::Utc;
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_sqlite::{
    Delivery, DeliveryKind, Error, FailureDisposition, SagaState, Scope, Store, Worker,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const DESTINATION: &str = "orders";
const ID: &str = "same-order";
const SAGA_MIGRATIONS: [i64; 4] = [202612030001, 202612030002, 202612300003, 202612300004];
const DOCUMENT_MIGRATIONS: [i64; 2] = [202612060004, 202612300002];

#[path = "saga_persistence/clock.rs"]
mod clock;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Order(u32);

impl SagaState for Order {
    const NAME: &'static str = "orders.state";
}

#[derive(Deserialize, Serialize)]
struct Change {
    id: String,
    quantity: u32,
    operation: Operation,
}

#[derive(Deserialize, Serialize)]
enum Operation {
    Insert,
    Save,
    RefuseAfterSave,
}

impl WireMessage for Change {
    const NAME: &'static str = "orders.change";
    const VERSION: u32 = 1;
}

async fn enqueue(
    store: &Store,
    tenant: &str,
    destination: &str,
    quantity: u32,
    operation: Operation,
) -> Uuid {
    let now = Utc::now();
    let envelope = Envelope::encode(&Change {
        id: ID.into(),
        quantity,
        operation,
    })
    .unwrap()
    .with_header("tenant".into(), "forged".into())
    .unwrap();
    let mut scope = store.begin().await.unwrap();
    let ids = scope
        .stage(
            "fixture",
            tenant,
            &envelope,
            &[Delivery::new(DeliveryKind::Local, destination, now)],
        )
        .await
        .unwrap();
    scope.commit(now).await.unwrap();
    ids[0]
}

async fn emit(scope: &mut Scope<'_>, change: &Change) {
    let tenant = scope.tenant().unwrap().to_owned();
    let envelope = scope.envelope().unwrap().unwrap();
    assert_eq!(
        envelope.decode::<Change>().unwrap().quantity,
        change.quantity
    );
    scope
        .stage(
            "orders",
            &tenant,
            &envelope,
            &[Delivery::new(DeliveryKind::Remote, "audit", Utc::now())],
        )
        .await
        .unwrap();
}

async fn state(store: &Store, tenant: &str, revision: i64, quantity: u32) {
    let saga = store.load_saga::<Order>(tenant, ID).await.unwrap().unwrap();
    assert_eq!((saga.tenant(), saga.id()), (tenant, ID));
    assert_eq!(saga.revision(), revision);
    assert_eq!(saga.state(), &Order(quantity));
}

async fn journal(store: &Store) -> Vec<(i64, bool, Vec<u8>)> {
    let mut scope = store.begin().await.unwrap();
    let rows =
        sqlx::query_as("SELECT version, success, checksum FROM _sqlx_migrations ORDER BY version")
            .fetch_all(scope.connection())
            .await
            .unwrap();
    scope.rollback().await.unwrap();
    rows
}

type PredecessorJob = (String, String, i64, Vec<u8>);

async fn predecessor_rows(store: &Store) -> (i64, Vec<PredecessorJob>) {
    let mut scope = store.begin().await.unwrap();
    let balance =
        sqlx::query_scalar("SELECT balance FROM raddle_example_balances WHERE name='account'")
            .fetch_one(scope.connection())
            .await
            .unwrap();
    let jobs = sqlx::query_as(
        "SELECT id, status, generation, envelope FROM raddle_jobs
         WHERE source='example.sqlite' ORDER BY id",
    )
    .fetch_all(scope.connection())
    .await
    .unwrap();
    scope.rollback().await.unwrap();
    (balance, jobs)
}

#[tokio::test]
async fn saga_state_and_outgoing_commit_or_roll_back_with_the_handler() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("saga.sqlite");
    let template = std::env::var_os("RADDLE_SQLITE_SAGA_PREDECESSOR");
    if let Some(template) = &template {
        std::fs::copy(template, &path).unwrap();
    }
    let mut migrations = sqlx::migrate!();
    let predecessor: Vec<_> = migrations
        .iter()
        .filter(|migration| !SAGA_MIGRATIONS.contains(&migration.version))
        .map(|migration| (migration.version, true, migration.checksum.to_vec()))
        .collect();
    let original = if template.is_some() {
        let store = Store::open(&path).await.unwrap();
        let baseline: Vec<_> = predecessor
            .iter()
            .filter(|(version, ..)| !DOCUMENT_MIGRATIONS.contains(version))
            .cloned()
            .collect();
        assert_eq!(
            baseline.len() + DOCUMENT_MIGRATIONS.len(),
            predecessor.len()
        );
        assert_eq!(journal(&store).await, baseline);
        let rows = predecessor_rows(&store).await;
        assert_eq!(rows.0, 25);
        assert_eq!(rows.1.len(), 1);
        assert_eq!(rows.1[0].1, "completed");
        store.close().await;

        // Bring the populated #654 file through the already-landed documents
        // migration before exercising saga persistence and incarnation fencing.
        let pool = sqlx::SqlitePool::connect_with(
            sqlx::sqlite::SqliteConnectOptions::new().filename(&path),
        )
        .await
        .unwrap();
        migrations
            .migrations
            .to_mut()
            .retain(|migration| !SAGA_MIGRATIONS.contains(&migration.version));
        migrations.run(&pool).await.unwrap();
        pool.close().await;
        Some(rows)
    } else {
        None
    };
    let store = Store::open(&path).await.unwrap();
    if let Some(original) = &original {
        assert_eq!(journal(&store).await, predecessor);
        assert_eq!(&predecessor_rows(&store).await, original);
    }
    store.migrate().await.unwrap();
    let expected: Vec<_> = sqlx::migrate!()
        .iter()
        .map(|migration| (migration.version, true, migration.checksum.to_vec()))
        .collect();
    assert_eq!(journal(&store).await, expected);
    if let Some(original) = &original {
        assert_eq!(&predecessor_rows(&store).await, original);
        let ids: Vec<_> = expected.iter().map(|(version, ..)| *version).collect();
        println!("saga upgrade retained predecessor checksums and custody; SQLx IDs: {ids:?}");
    }
    let mut worker = Worker::try_new(store.clone(), Duration::from_secs(10)).unwrap();
    worker
        .handle::<Change, _>(DESTINATION, Codecs::default(), |change, scope| {
            Box::pin(async move {
                assert_ne!(scope.tenant(), Some("forged"));
                let loaded = scope.load_saga::<Order>(&change.id).await.unwrap();
                match change.operation {
                    Operation::Insert => {
                        assert!(loaded.is_none());
                        let inserted = scope
                            .insert_saga(&change.id, Order(change.quantity))
                            .await
                            .unwrap();
                        assert_eq!(inserted.revision(), 1);
                        assert!(inserted.last_modified().is_some());
                        assert_eq!(
                            scope
                                .load_saga::<Order>(&change.id)
                                .await
                                .unwrap()
                                .unwrap()
                                .last_modified(),
                            inserted.last_modified()
                        );
                    }
                    Operation::Save | Operation::RefuseAfterSave => {
                        let mut saga = loaded.unwrap();
                        let prior = saga.last_modified().unwrap();
                        saga.state_mut().0 = change.quantity;
                        scope.save_saga(&mut saga).await.unwrap();
                        assert!(saga.last_modified().unwrap() > prior);
                        assert_eq!(
                            scope
                                .load_saga::<Order>(&change.id)
                                .await
                                .unwrap()
                                .unwrap()
                                .last_modified(),
                            saga.last_modified()
                        );
                        emit(scope, &change).await;
                        if matches!(change.operation, Operation::RefuseAfterSave) {
                            return Err(FailureDisposition::Reject);
                        }
                    }
                }
                Ok(())
            })
        })
        .unwrap();
    for (tenant, quantity) in [("tenant-a", 10), ("tenant-b", 20)] {
        let before = clock::now(&store).await;
        let job = enqueue(&store, tenant, DESTINATION, quantity, Operation::Insert).await;
        assert!(worker.run_once().await.unwrap());
        let inserted = store.load_saga::<Order>(tenant, ID).await.unwrap().unwrap();
        assert!((before..=clock::now(&store).await).contains(&inserted.last_modified().unwrap()));
        assert_eq!(
            store.inspect(tenant, job).await.unwrap().unwrap().status,
            "completed"
        );
    }
    state(&store, "tenant-a", 1, 10).await;
    assert!(
        store
            .load_saga::<Order>("tenant-c", ID)
            .await
            .unwrap()
            .is_none()
    );
    let stale = store
        .load_saga::<Order>("tenant-a", ID)
        .await
        .unwrap()
        .unwrap();

    let neighbor = store
        .load_saga::<Order>("tenant-b", ID)
        .await
        .unwrap()
        .unwrap();
    let before = clock::next_tick(&store, neighbor.last_modified().unwrap()).await;
    let winner = enqueue(&store, "tenant-a", DESTINATION, 11, Operation::Save).await;
    assert!(worker.run_once().await.unwrap());
    let committed = store
        .load_saga::<Order>("tenant-a", ID)
        .await
        .unwrap()
        .unwrap();
    let stamp = committed.last_modified().unwrap();
    assert!((before..=clock::now(&store).await).contains(&stamp));
    assert_eq!(
        store
            .load_saga::<Order>("tenant-b", ID)
            .await
            .unwrap()
            .unwrap()
            .last_modified(),
        neighbor.last_modified()
    );
    clock::next_tick(&store, stamp).await;
    let refused = enqueue(
        &store,
        "tenant-a",
        DESTINATION,
        99,
        Operation::RefuseAfterSave,
    )
    .await;
    let healthy = enqueue(&store, "tenant-b", DESTINATION, 21, Operation::Save).await;
    for _ in 0..2 {
        assert!(worker.run_once().await.unwrap());
    }
    assert!(!worker.run_once().await.unwrap());

    let mut conflict = Worker::try_new(store.clone(), Duration::from_secs(10)).unwrap();
    conflict
        .handle::<Change, _>("stale", Codecs::default(), move |change, scope| {
            let mut stale = stale.clone();
            Box::pin(async move {
                emit(scope, &change).await;
                stale.state_mut().0 = change.quantity;
                assert!(matches!(
                    scope.save_saga(&mut stale).await,
                    Err(Error::SagaConflict)
                ));
                // Even a caught conflict cannot commit the outgoing effect or mark this job completed.
                Ok(())
            })
        })
        .unwrap();
    let loser = enqueue(&store, "tenant-a", "stale", 98, Operation::Save).await;
    assert!(conflict.run_once().await.unwrap());

    let saved_a = store
        .load_saga::<Order>("tenant-a", ID)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved_a.last_modified(), Some(stamp));
    let saved_b = store
        .load_saga::<Order>("tenant-b", ID)
        .await
        .unwrap()
        .unwrap();
    clock::next_tick(&store, saved_b.last_modified().unwrap()).await;
    conflict
        .handle::<Change, _>("foreign", Codecs::default(), move |change, scope| {
            let mut foreign = saved_a.clone();
            Box::pin(async move {
                assert_eq!(scope.tenant(), Some("tenant-b"));
                // The tenant-B row also has revision two. The revision alone is not authority.
                assert_eq!(
                    scope
                        .load_saga::<Order>(&change.id)
                        .await
                        .unwrap()
                        .unwrap()
                        .revision(),
                    foreign.revision()
                );
                foreign.state_mut().0 = change.quantity;
                assert!(matches!(
                    scope.save_saga(&mut foreign).await,
                    Err(Error::Invalid(_))
                ));
                Err(FailureDisposition::Reject)
            })
        })
        .unwrap();
    let forbidden = enqueue(&store, "tenant-b", "foreign", 97, Operation::Save).await;
    assert!(conflict.run_once().await.unwrap());

    store.close().await;
    let fresh = Store::open(path).await.unwrap();
    if let Some(original) = &original {
        assert_eq!(&predecessor_rows(&fresh).await, original);
    }
    state(&fresh, "tenant-a", 2, 11).await;
    state(&fresh, "tenant-b", 2, 21).await;
    assert_eq!(
        fresh
            .load_saga::<Order>("tenant-a", ID)
            .await
            .unwrap()
            .unwrap()
            .last_modified(),
        Some(stamp)
    );
    assert_eq!(
        fresh
            .load_saga::<Order>("tenant-b", ID)
            .await
            .unwrap()
            .unwrap()
            .last_modified(),
        saved_b.last_modified()
    );
    for (tenant, job, expected) in [
        ("tenant-a", winner, "completed"),
        ("tenant-a", refused, "dead"),
        ("tenant-a", loser, "ready"),
        ("tenant-b", forbidden, "dead"),
        ("tenant-b", healthy, "completed"),
    ] {
        assert_eq!(
            fresh.inspect(tenant, job).await.unwrap().unwrap().status,
            expected
        );
    }
    let published = fresh
        .claim(
            DeliveryKind::Remote,
            10,
            Duration::from_secs(10),
            Utc::now(),
        )
        .await
        .unwrap();
    let committed: Vec<_> = published
        .iter()
        .map(|claim| {
            (
                claim.tenant(),
                claim
                    .envelope()
                    .unwrap()
                    .decode::<Change>()
                    .unwrap()
                    .quantity,
            )
        })
        .collect();
    assert_eq!(committed, [("tenant-a", 11), ("tenant-b", 21)]);
    fresh.close().await;
}
