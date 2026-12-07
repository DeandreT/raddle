//! One scenario uses a tenant-scoped event store and a separate SQLite read model.
#![cfg(feature = "scenarios")]
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use chrono::Utc;
use raddle::wire::{Envelope, WireMessage};
use raddle::{ExecutionError, Request, RuntimeBuilder};
use raddle_postgres::Store;
use raddle_postgres::events::{EventError, EventStream, ExpectedRevision};
use raddle_testkit::scenario::{Checks, run};
use serde::{Deserialize, Serialize};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use sqlx::{PgPool, SqlitePool};
use tokio::sync::Notify;
use uuid::Uuid;

const BUDGET: Duration = Duration::from_secs(12);
const RESERVATION: Uuid = Uuid::from_u128(1707);
const CASE: Uuid = Uuid::from_u128(1708);

struct Stores {
    reservations: Store,
    read_model: SqlitePool,
    _directory: tempfile::TempDir,
}

#[derive(Debug, thiserror::Error)]
enum FixtureError {
    #[error("event operation failed")]
    Event(#[from] EventError),
    #[error("store operation failed")]
    Postgres(#[from] raddle_postgres::Error),
    #[error("read model operation failed")]
    Database(#[from] sqlx::Error),
    #[error("could not create fixture directory")]
    File(#[from] std::io::Error),
}

#[derive(Debug, Serialize, Deserialize)]
struct Reserved(i32);

impl WireMessage for Reserved {
    const NAME: &'static str = "scenario.multi-store.reserved";
    const VERSION: u32 = 1;
}

#[derive(Default)]
struct Overlap {
    staged: Notify,
    competitor: Notify,
    release: Notify,
    independent_committed: AtomicBool,
}

enum Coordination {
    Hold(Arc<Overlap>),
    Compete(Arc<Overlap>),
    Independent,
}

struct Reserve {
    stream: EventStream,
    units: i32,
    coordination: Coordination,
}

impl Request for Reserve {
    type Reply = u64;
    type Error = EventError;
}

fn stream(tenant: &str) -> EventStream {
    EventStream::new(tenant, RESERVATION, "fixture.reservation", 1).unwrap()
}

async fn reserve(store: Store, request: Reserve) -> Result<u64, EventError> {
    let mut scope = store.begin().await?;
    if let Coordination::Compete(sync) = &request.coordination {
        sync.staged.notified().await;
        sync.competitor.notify_one();
    }
    let next = Envelope::encode(&Reserved(request.units))?.correlated(CASE, RESERVATION)?;
    let result = scope
        .append_events(&request.stream, ExpectedRevision::Exact(1), &[next])
        .await;
    let appended = match result {
        Ok(value) => value,
        Err(error) => {
            scope.rollback().await?;
            return Err(error);
        }
    };
    if let Coordination::Hold(sync) = &request.coordination {
        sync.staged.notify_one();
        sync.release.notified().await;
    }
    scope.commit(Utc::now()).await?;
    Ok(appended.revision)
}

async fn projection(stores: &Stores, checks: &mut Checks) -> Result<(), FixtureError> {
    let mut source = stores.reservations.begin().await?;
    let mut model = stores.read_model.begin().await?;
    let mut correlated = Vec::new();
    for tenant in ["tenant-a", "tenant-b"] {
        let events = source.load_events(&stream(tenant), 0, 8).await?;
        let mut units = 0;
        for event in &events {
            units += event
                .envelope
                .decode::<Reserved>()
                .map_err(EventError::from)?
                .0;
            if event.revision > 1 {
                checks.correlated(&event.envelope, CASE);
                correlated.push((event.stream.tenant().to_owned(), event.revision));
            }
        }
        sqlx::query(
            "INSERT INTO reservations (tenant, reservation, units, revision) VALUES (?, ?, ?, ?)",
        )
        .bind(tenant)
        .bind(RESERVATION.to_string())
        .bind(units)
        .bind(i64::try_from(events.len()).unwrap())
        .execute(&mut *model)
        .await?;
    }
    source.rollback().await?;
    model.commit().await?;
    checks.keys(
        "caused source revisions",
        correlated,
        |key| key,
        [("tenant-a".into(), 2), ("tenant-b".into(), 2)],
    );
    Ok(())
}

#[sqlx::test(migrations = false)]
#[ignore = "requires an isolated PostgreSQL via DATABASE_URL; SQLite uses a fresh case file"]
async fn declared_event_store_and_read_model_observe_the_same_boundary_revision(pool: PgPool) {
    run(
        BUDGET,
        async {
            let directory = tempfile::tempdir()?;
            let read_model = SqlitePoolOptions::new().max_connections(1).connect_with(
                SqliteConnectOptions::new().filename(directory.path().join("reservations.sqlite"))
                    .create_if_missing(true)
            ).await?;
            sqlx::query(
                "CREATE TABLE reservations (tenant text, reservation text, units integer, revision integer,
                 PRIMARY KEY (tenant, reservation))"
            ).execute(&read_model).await?;
            let reservations = Store::new(pool);
            reservations.migrate().await?;
            let mut seed = reservations.begin().await?;
            seed.append_messages(&stream("tenant-a"), ExpectedRevision::NoStream, &[Reserved(10)]).await?;
            seed.append_messages(&stream("tenant-b"), ExpectedRevision::NoStream, &[Reserved(20)]).await?;
            seed.commit(Utc::now()).await?;
            Ok::<_, FixtureError>(Stores { reservations, read_model, _directory: directory })
        },
        |stores| async move {
            let mut builder = RuntimeBuilder::try_new(3).unwrap();
            let source = stores.reservations.clone();
            builder.handle(move |request: Reserve| reserve(source.clone(), request)).unwrap();
            let runtime = builder.build();
            let overlap = Arc::new(Overlap::default());
            let within_boundary = runtime.invoke(Reserve {
                stream: stream("tenant-a"), units: 4, coordination: Coordination::Hold(overlap.clone()),
            });
            let same_boundary = async {
                let refusal = runtime.invoke(Reserve {
                    stream: stream("tenant-a"), units: 90, coordination: Coordination::Compete(overlap.clone()),
                }).await;
                (refusal, overlap.independent_committed.load(Ordering::Acquire))
            };
            let outside_boundary = async {
                overlap.competitor.notified().await;
                let written = runtime.invoke(Reserve {
                    stream: stream("tenant-b"), units: 7, coordination: Coordination::Independent,
                }).await;
                overlap.independent_committed.store(written.is_ok(), Ordering::Release);
                overlap.release.notify_one();
                written
            };
            let (winner, (refusal, overlapped), independent) =
                tokio::join!(within_boundary, same_boundary, outside_boundary);
            Ok((stores, winner, refusal, independent, overlapped))
        },
        |(stores, winner, refusal, independent, overlapped)| async move {
            let mut checks = Checks::default();
            checks.require(matches!(winner, Ok(2)), "held aggregate advanced by one revision");
            checks.require(matches!(independent, Ok(2)), "independent tenant advanced concurrently");
            checks.require(overlapped, "same-boundary contender waited for the held transaction");
            checks.refused("same boundary stale write", &refusal, |error| {
                matches!(error, ExecutionError::Handler(EventError::RevisionConflict { .. }))
            });
            let before: i64 = sqlx::query_scalar("SELECT count(*) FROM reservations")
                .fetch_one(&stores.read_model).await.unwrap();
            checks.require(before == 0, "read model was not silently updated by the write handler");
            projection(&stores, &mut checks).await.unwrap();
            let actual: Vec<(String, String, i64, i64)> =
                sqlx::query_as("SELECT tenant, reservation, units, revision FROM reservations")
                    .fetch_all(&stores.read_model).await.unwrap();
            checks.keys("SQLite read model rows", actual, |row| row, [
                ("tenant-a".into(), RESERVATION.to_string(), 14, 2),
                ("tenant-b".into(), RESERVATION.to_string(), 27, 2),
            ]);
            stores.read_model.close().await;
            checks
        },
    ).await.unwrap();
}
