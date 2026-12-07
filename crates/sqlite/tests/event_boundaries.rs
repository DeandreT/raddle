//! Tagged stream decisions and write custody on a real, reopened SQLite file.
#![allow(clippy::unwrap_used)]

use std::{path::Path, time::Duration};

use chrono::Utc;
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_sqlite::{
    Delivery, DeliveryKind, Error, FailureDisposition, Store, Worker,
    events::{
        Boundary, BoundaryDecision, BoundaryExistence, EventError, EventStream, ExpectedRevision,
        TaggedEvent, TaggedWrite,
    },
};
use serde::{Deserialize, Serialize};
use sqlx::{Connection, SqliteConnection, migrate::Migrate, sqlite::SqliteConnectOptions};
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
struct Hold(Uuid);

impl WireMessage for Hold {
    const NAME: &'static str = "tests.hold";
    const VERSION: u32 = 1;
}

fn stream(tenant: &str, id: Uuid) -> EventStream {
    EventStream::new(tenant, id, "tests.inventory", 1).unwrap()
}

async fn committed_legacy_event(path: &Path) -> Uuid {
    let options = SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(true);
    let mut connection = SqliteConnection::connect_with(&options).await.unwrap();
    let migrations = sqlx::migrate!();
    connection.ensure_migrations_table().await.unwrap();
    for migration in migrations
        .iter()
        .filter(|migration| migration.version < 202612060011)
    {
        connection.apply(migration).await.unwrap();
    }
    connection.close().await.unwrap();
    let old = Store::open(path).await.unwrap();
    let id = Uuid::new_v4();
    let mut scope = old.begin().await.unwrap();
    scope
        .append_messages(&stream("east", id), ExpectedRevision::NoStream, &[Hold(id)])
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    old.close().await;
    id
}

async fn commit_decision(store: &Store, boundary: Boundary, id: Uuid) -> Result<(), EventError> {
    let now = Utc::now();
    let mut scope = store.begin().await.unwrap();
    sqlx::query("INSERT INTO holds(id) VALUES(?)")
        .bind(id.to_string())
        .execute(scope.connection())
        .await
        .unwrap();
    let envelope = Envelope::encode(&Hold(id)).unwrap();
    scope
        .stage(
            "hold",
            "east",
            &envelope,
            &[Delivery::new(DeliveryKind::Remote, "recorded", now)],
        )
        .await
        .unwrap();
    let revision = scope
        .append_at_boundary(
            boundary,
            &stream("east", id),
            ExpectedRevision::NoStream,
            &[TaggedEvent {
                envelope: &envelope,
                tags: &["sku-a", "warehouse-one"],
            }],
        )
        .await;
    match revision {
        Ok(revision) => {
            assert_eq!(revision, 1);
            scope.commit(now).await.unwrap();
            Ok(())
        }
        Err(error) => {
            assert!(matches!(scope.commit(now).await, Err(Error::RollbackOnly)));
            Err(error)
        }
    }
}

#[tokio::test]
async fn independent_readers_cannot_commit_conflicting_cross_stream_decisions() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("boundary.db");
    let legacy = committed_legacy_event(&path).await;
    let first = Store::open(&path).await.unwrap();
    first.migrate().await.unwrap();
    let retained = first
        .load_events(&stream("east", legacy), 0, 2)
        .await
        .unwrap()
        .unwrap();
    let retained: Hold = Codecs::default()
        .decode(&retained.events[0].envelope)
        .unwrap();
    assert_eq!(retained.0, legacy);
    let second = Store::open(&path).await.unwrap();
    second.migrate().await.unwrap();
    let mut scope = first.begin().await.unwrap();
    sqlx::query("CREATE TABLE holds(id TEXT PRIMARY KEY)")
        .execute(scope.connection())
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    let query = ["sku-a", "warehouse-one"];
    assert!(matches!(
        first
            .load_boundary("east", &query, BoundaryExistence::RequireExisting, 4)
            .await,
        Err(EventError::BoundaryMissing)
    ));
    let a = first
        .load_boundary("east", &query, BoundaryExistence::AllowEmpty, 4)
        .await
        .unwrap();
    let b = second
        .load_boundary("east", &query, BoundaryExistence::AllowEmpty, 4)
        .await
        .unwrap();
    assert!(a.events().is_empty() && b.events().is_empty());

    let other = Store::open(directory.path().join("other.db"))
        .await
        .unwrap();
    other.migrate().await.unwrap();
    let wrong = other
        .load_boundary("east", &query, BoundaryExistence::AllowEmpty, 4)
        .await
        .unwrap();
    let id = Uuid::new_v4();
    let event = Envelope::encode(&Hold(id)).unwrap();
    let mut scope = first.begin().await.unwrap();
    assert!(matches!(
        scope
            .append_at_boundary(
                wrong,
                &stream("east", id),
                ExpectedRevision::NoStream,
                &[TaggedEvent {
                    envelope: &event,
                    tags: &query
                }],
            )
            .await,
        Err(EventError::Invalid(_))
    ));
    assert!(matches!(
        scope.commit(Utc::now()).await,
        Err(Error::RollbackOnly)
    ));
    assert!(
        first
            .load_events(&stream("east", id), 0, 2)
            .await
            .unwrap()
            .is_none()
    );
    other.close().await;

    let mut unrelated = second.begin().await.unwrap();
    for (tenant, tags) in [("east", &["sku-b"][..]), ("west", &["sku-a"][..])] {
        let id = Uuid::new_v4();
        let envelope = Envelope::encode(&Hold(id)).unwrap();
        unrelated
            .append_tagged_events(
                &stream(tenant, id),
                ExpectedRevision::NoStream,
                &[TaggedEvent {
                    envelope: &envelope,
                    tags,
                }],
            )
            .await
            .unwrap();
    }
    unrelated.commit(Utc::now()).await.unwrap();

    let (id_a, id_b) = (Uuid::new_v4(), Uuid::new_v4());
    let (left, right) = tokio::join!(
        commit_decision(&first, a, id_a),
        commit_decision(&second, b, id_b)
    );
    let winner = match (left, right) {
        (Ok(()), Err(EventError::BoundaryConflict)) => id_a,
        (Err(EventError::BoundaryConflict), Ok(())) => id_b,
        other => panic!("unexpected decisions: {other:?}"),
    };
    let one = first
        .load_boundary("east", &query, BoundaryExistence::RequireExisting, 1)
        .await
        .unwrap();
    assert_eq!(one.events().len(), 1);
    assert_eq!(
        (one.events()[0].stream, one.events()[0].revision),
        (winner, 1)
    );
    let mut scope = first.begin().await.unwrap();
    let holds: Vec<String> = sqlx::query_scalar("SELECT id FROM holds")
        .fetch_all(scope.connection())
        .await
        .unwrap();
    assert_eq!(holds, [winner.to_string()]);
    scope.rollback().await.unwrap();
    let pending = first
        .claim_for(
            DeliveryKind::Remote,
            "recorded",
            8,
            Duration::from_secs(10),
            Utc::now(),
        )
        .await
        .unwrap();
    assert_eq!(pending.len(), 1);
    let outgoing: Hold = Codecs::default()
        .decode(&pending[0].envelope().unwrap())
        .unwrap();
    assert_eq!(outgoing.0, winner);
    first.close().await;
    second.close().await;

    let reopened = Store::open(&path).await.unwrap();
    let active = reopened
        .load_boundary("east", &["sku-a"], BoundaryExistence::RequireExisting, 2)
        .await
        .unwrap();
    assert_eq!(active.events()[0].stream, winner);
    let id = Uuid::new_v4();
    let envelope = Envelope::encode(&Hold(id)).unwrap();
    let mut scope = reopened.begin().await.unwrap();
    scope
        .stage(
            "test",
            "east",
            &envelope,
            &[Delivery::new(
                DeliveryKind::Local,
                "guarded-hold",
                Utc::now(),
            )],
        )
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    let mut worker = Worker::try_new(reopened.clone(), Duration::from_secs(10)).unwrap();
    worker
        .handle(
            "guarded-hold",
            Codecs::default(),
            move |message: Hold, scope| {
                Box::pin(async move {
                    let tenant = scope.tenant().unwrap().to_owned();
                    let snapshot = scope
                        .load_boundary(&tenant, &["sku-a"], BoundaryExistence::RequireExisting, 4)
                        .await
                        .map_err(|_| FailureDisposition::Reject)?;
                    assert_eq!(snapshot.events()[0].stream, winner);
                    let event = Envelope::encode(&message).unwrap();
                    snapshot
                        .append(
                            &stream(&tenant, message.0),
                            ExpectedRevision::NoStream,
                            &[TaggedEvent {
                                envelope: &event,
                                tags: &["sku-a"],
                            }],
                        )
                        .await
                        .map_err(|_| FailureDisposition::Reject)?;
                    Ok(())
                })
            },
        )
        .unwrap();
    assert!(worker.run_once().await.unwrap());
    assert!(matches!(
        reopened
            .load_boundary("east", &query, BoundaryExistence::RequireExisting, 1)
            .await,
        Err(EventError::BoundaryLimit)
    ));
    let both = reopened
        .load_boundary("east", &query, BoundaryExistence::RequireExisting, 2)
        .await
        .unwrap();
    assert_eq!(
        both.events()
            .iter()
            .map(|event| event.stream)
            .collect::<Vec<_>>(),
        [winner, id]
    );
    reopened.close().await;
}

#[tokio::test]
async fn registered_handler_loads_dynamic_tags_for_the_claimed_tenant() {
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("registered.db");
    let store = Store::open(&file).await.unwrap();
    store.migrate().await.unwrap();
    let matching = Uuid::new_v4();
    let missing = Uuid::new_v4();
    let seed = Uuid::new_v4();
    let now = Utc::now();
    let mut scope = store.begin().await.unwrap();
    for (tenant, tag) in [("east", matching), ("west", missing)] {
        scope
            .append_tagged_events(
                &stream(tenant, seed),
                ExpectedRevision::NoStream,
                &[TaggedEvent {
                    envelope: &Envelope::encode(&Hold(seed)).unwrap(),
                    tags: &[&tag.to_string()],
                }],
            )
            .await
            .unwrap();
    }
    for id in [matching, missing] {
        let command = Envelope::encode(&Hold(id))
            .unwrap()
            .with_header("tenant".into(), "west".into())
            .unwrap();
        scope
            .stage(
                "test",
                "east",
                &command,
                &[Delivery::new(DeliveryKind::Local, "guarded", now)],
            )
            .await
            .unwrap();
    }
    scope.commit(now).await.unwrap();

    let mut worker = Worker::try_new(store.clone(), Duration::from_secs(10)).unwrap();
    worker
        .handle_boundary::<Hold, _, _>(
            "guarded",
            Codecs::default(),
            BoundaryExistence::RequireExisting,
            4,
            |command| vec![command.0.to_string()],
            move |command, events| {
                assert_eq!(command.0, matching);
                assert_eq!(events[0].stream, seed);
                Ok(BoundaryDecision {
                    stream: stream("east", command.0),
                    expected: ExpectedRevision::NoStream,
                    events: vec![TaggedWrite {
                        envelope: Envelope::encode(&command).unwrap(),
                        tags: vec![command.0.to_string()],
                    }],
                    outgoing: vec![(
                        Envelope::encode(&command).unwrap(),
                        vec![Delivery::new(DeliveryKind::Remote, "recorded", now)],
                    )],
                })
            },
        )
        .unwrap();
    assert!(worker.run_once().await.unwrap());
    assert!(worker.run_once().await.unwrap());
    assert!(!worker.run_once().await.unwrap());
    assert!(
        store
            .load_events(&stream("east", matching), 0, 4)
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        store
            .load_events(&stream("east", missing), 0, 4)
            .await
            .unwrap()
            .is_none()
    );
    let outgoing = store
        .claim_for(
            DeliveryKind::Remote,
            "recorded",
            4,
            Duration::from_secs(5),
            Utc::now(),
        )
        .await
        .unwrap();
    assert_eq!(outgoing.len(), 1);
    let recorded = Codecs::default()
        .decode::<Hold>(&outgoing[0].envelope().unwrap())
        .unwrap();
    assert_eq!(recorded.0, matching);
}
