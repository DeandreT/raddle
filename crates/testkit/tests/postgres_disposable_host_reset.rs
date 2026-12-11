//! Full fixture reset and provider-only clears operate on different custody.
#![allow(clippy::unwrap_used)]

use std::convert::Infallible;
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use raddle::wire::{Envelope, WireMessage};
use raddle_host::{Host, RestartPolicy, ServiceFailure};
use raddle_postgres::{Delivery, DeliveryKind, Store};
use raddle_sqlite::{CustodyCounts, Store as SqliteStore, native_queue::Queue as SqliteQueue};
use raddle_testkit::host_fixture::{DisposableHost, ResetError};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::sync::watch;

const BUDGET: Duration = Duration::from_secs(10);

#[derive(Deserialize, Serialize)]
struct Work;

impl WireMessage for Work {
    const NAME: &'static str = "reset-fixture.work";
    const VERSION: u32 = 1;
}

async fn seed_envelopes(pg: &Store, sqlite: &SqliteStore, now: DateTime<Utc>) {
    let future = now + TimeDelta::hours(1);
    let message = Envelope::encode(&Work).unwrap();
    let mut scope = pg.begin().await.unwrap();
    scope
        .stage(
            "fixture",
            "declared",
            &message,
            &[
                Delivery::new(DeliveryKind::Local, "ready", now),
                Delivery::new(DeliveryKind::Local, "scheduled", future),
                Delivery::new(DeliveryKind::SameStoreQueue, "same-store-ready", now),
                Delivery::new(DeliveryKind::SameStoreQueue, "same-store-scheduled", future),
            ],
        )
        .await
        .unwrap();
    scope.commit(now).await.unwrap();

    let mut scope = sqlite.begin().await.unwrap();
    let ready = raddle_sqlite::Delivery::new(raddle_sqlite::DeliveryKind::Local, "ready", now);
    let scheduled =
        raddle_sqlite::Delivery::new(raddle_sqlite::DeliveryKind::Local, "later", future);
    scope
        .stage("fixture", "declared", &message, &[ready])
        .await
        .unwrap();
    scope
        .stage_scheduled("fixture", "declared", &message, &[scheduled])
        .await
        .unwrap();
    scope.commit(now).await.unwrap();
    let counts = pg.statistics("declared").await.unwrap();
    assert_eq!((counts.ready, counts.due), (4, 2));
    let counts = sqlite.custody_counts("declared").await.unwrap();
    assert_eq!((counts.incoming, counts.scheduled), (1, 1));
}

async fn native_counts(sqlite: &SqliteStore) -> [(i64, i64); 2] {
    let mut scope = sqlite.begin().await.unwrap();
    // SQLite's queue table names encode the aliases a=61 and b=62.
    let selected = sqlx::query_as(
        "SELECT (SELECT count(*) FROM raddle_native_queue_61),
                (SELECT count(*) FROM raddle_native_queue_61_scheduled)",
    )
    .fetch_one(scope.connection())
    .await
    .unwrap();
    let other = sqlx::query_as(
        "SELECT (SELECT count(*) FROM raddle_native_queue_62),
                (SELECT count(*) FROM raddle_native_queue_62_scheduled)",
    )
    .fetch_one(scope.connection())
    .await
    .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    [selected, other]
}

#[sqlx::test(migrations = false)]
#[ignore = "requires a task-owned disposable PostgreSQL cluster via DATABASE_URL"]
async fn disposable_host_resets_only_registered_postgres_and_sqlite_participants(database: PgPool) {
    let database_name: String = sqlx::query_scalar("SELECT current_database()")
        .fetch_one(&database)
        .await
        .unwrap();
    sqlx::query("CREATE SCHEMA fixture_app")
        .execute(&database)
        .await
        .unwrap();
    let pg_pool = PgPoolOptions::new()
        .connect_with(
            database
                .connect_options()
                .as_ref()
                .clone()
                .options([("search_path", "fixture_app")]),
        )
        .await
        .unwrap();
    let pg = Store::new(pg_pool.clone());
    pg.migrate().await.unwrap();
    sqlx::raw_sql("CREATE TABLE business(value INT, guard UUID); INSERT INTO business VALUES (41)")
        .execute(&pg_pool)
        .await
        .unwrap();

    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("fixture.sqlite");
    let sqlite = SqliteStore::open(&file).await.unwrap();
    sqlite.migrate().await.unwrap();
    let declared_sqlite = SqliteQueue::new("main", "a").unwrap();
    let other_sqlite = SqliteQueue::new("main", "b").unwrap();
    let now = Utc::now();
    let future = now + TimeDelta::hours(1);
    for queue in [&declared_sqlite, &other_sqlite] {
        queue.provision(&sqlite).await.unwrap();
        queue
            .send(&sqlite, &Envelope::encode(&Work).unwrap())
            .await
            .unwrap();
        queue
            .schedule(&sqlite, &Envelope::encode(&Work).unwrap(), future)
            .await
            .unwrap();
    }
    let mut scope = sqlite.begin().await.unwrap();
    sqlx::raw_sql("CREATE TABLE business(value INTEGER); INSERT INTO business VALUES (72)")
        .execute(scope.connection())
        .await
        .unwrap();
    scope
        .stage(
            "fixture",
            "neighbor",
            &Envelope::encode(&Work).unwrap(),
            &[raddle_sqlite::Delivery::new(
                raddle_sqlite::DeliveryKind::Local,
                "ready",
                now,
            )],
        )
        .await
        .unwrap();
    scope.commit(now).await.unwrap();
    let neighbor = sqlite.custody_counts("neighbor").await.unwrap();
    assert_ne!(neighbor, CustodyCounts::default());

    seed_envelopes(&pg, &sqlite, now).await;
    pg.clear_envelope_storage(&database_name).await.unwrap();
    sqlite
        .clear_tenant_custody(&file, "declared")
        .await
        .unwrap();
    assert_eq!(pg.statistics("declared").await.unwrap().ready, 0);
    assert_eq!(native_counts(&sqlite).await, [(1, 1); 2]);
    seed_envelopes(&pg, &sqlite, now).await;

    // PostgreSQL must refuse to widen its operation to an application table.
    sqlx::query("ALTER TABLE business ADD CONSTRAINT keep_app_table FOREIGN KEY (guard) REFERENCES raddle_jobs(id)")
        .execute(&pg_pool).await.unwrap();
    let (loaded, mut readiness) = watch::channel(false);
    let mut host = Host::new(BUDGET).unwrap();
    host.service("storage", RestartPolicy::NEVER, {
        let loaded = loaded.clone();
        let pg = pg.clone();
        let sqlite = sqlite.clone();
        move |mut context| {
            let pg = pg.clone();
            let sqlite = sqlite.clone();
            let loaded = loaded.clone();
            async move {
                if !pg.is_available().await || sqlite.custody_counts("neighbor").await.is_err() {
                    return Err(ServiceFailure::Permanent);
                }
                context.set_ready(true);
                loaded.send_replace(true);
                context.cancelled().await;
                Ok(())
            }
        }
    })
    .unwrap();
    let host_handle = host.handle();
    let mut fixture = DisposableHost::new(host);
    fixture
        .register_reset("sqlite-envelope", {
            let sqlite = sqlite.clone();
            let file = file.clone();
            move || {
                let sqlite = sqlite.clone();
                let file = file.clone();
                async move {
                    sqlite
                        .clear_tenant_custody(&file, "declared")
                        .await
                        .map(|_| ())
                }
            }
        })
        .unwrap()
        .register_reset("postgres-envelope", {
            let pg = pg.clone();
            move || {
                let pg = pg.clone();
                let database_name = database_name.clone();
                async move { pg.clear_envelope_storage(&database_name).await }
            }
        })
        .unwrap()
        .register_reset("sqlite-queue", {
            let sqlite = sqlite.clone();
            move || {
                let sqlite = sqlite.clone();
                let queue = declared_sqlite.clone();
                async move { queue.purge(&sqlite).await.map(|_| ()) }
            }
        })
        .unwrap();

    let error = fixture.reset(BUDGET).await.unwrap_err();
    assert!(matches!(error, ResetError::Participant { name, source }
        if name.as_str() == "postgres-envelope"
            && matches!(source.downcast_ref::<raddle_postgres::Error>(), Some(raddle_postgres::Error::Database(_)))));
    assert_eq!(
        sqlite.custody_counts("declared").await.unwrap(),
        CustodyCounts::default()
    );
    assert_eq!(pg.statistics("declared").await.unwrap().ready, 4);
    assert_eq!(native_counts(&sqlite).await, [(1, 1); 2]);
    sqlx::query("ALTER TABLE business DROP CONSTRAINT keep_app_table")
        .execute(&pg_pool)
        .await
        .unwrap();

    for _ in 0..2 {
        fixture.reset(BUDGET).await.unwrap();
        assert_eq!(pg.statistics("declared").await.unwrap().ready, 0);
        assert_eq!(
            sqlite.custody_counts("declared").await.unwrap(),
            CustodyCounts::default()
        );
        assert_eq!(sqlite.custody_counts("neighbor").await.unwrap(), neighbor);
        assert_eq!(native_counts(&sqlite).await, [(0, 0), (1, 1)]);
        let app_row: i32 = sqlx::query_scalar("SELECT value FROM business")
            .fetch_one(&pg_pool)
            .await
            .unwrap();
        assert_eq!(app_row, 41);
        let mut scope = sqlite.begin().await.unwrap();
        let app_row: i64 = sqlx::query_scalar("SELECT value FROM business")
            .fetch_one(scope.connection())
            .await
            .unwrap();
        assert_eq!(app_row, 72);
        scope.commit(Utc::now()).await.unwrap();
    }
    fixture
        .run(
            BUDGET,
            async {
                readiness.wait_for(|ready| *ready).await.unwrap();
                Ok::<_, Infallible>(())
            },
            |()| async {
                seed_envelopes(&pg, &sqlite, Utc::now()).await;
                Ok(())
            },
        )
        .await
        .unwrap();
    assert!(!host_handle.snapshot().running);
    sqlite.close().await;
    pg_pool.close().await;
    database.close().await;
}
