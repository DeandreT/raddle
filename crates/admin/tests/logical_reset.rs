//! Selected-store admin reset through normal workers and the compiled rebuild CLI.
#![allow(clippy::unwrap_used)]

use std::{process::Command, time::Duration};

use chrono::Utc;
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_postgres::{
    Delivery, DeliveryKind, JobStatus, LogicalDeduplicationMode, RetryPolicy, Store, Worker,
};
use serde::{Deserialize, Serialize};
use sqlx::postgres::PgPoolOptions;
use sqlx::{ConnectOptions, PgPool};
use uuid::Uuid;

const TENANT: &str = "tenant";
const ROUTE: &str = "reset-witness";
const LOGICAL_ID: &str = "same-key";

#[derive(Deserialize, Serialize)]
struct Input(Uuid);

impl WireMessage for Input {
    const NAME: &'static str = "test.logical-reset";
    const VERSION: u32 = 1;
}

async fn store_in(pool: &PgPool, search_path: &'static str) -> (PgPool, Store) {
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .after_connect(move |connection, _| {
            Box::pin(async move {
                sqlx::query("SELECT pg_catalog.set_config('search_path', $1, false)")
                    .bind(search_path)
                    .execute(connection)
                    .await?;
                Ok(())
            })
        })
        .connect_with(pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    sqlx::raw_sql(
        "CREATE TABLE app_effects (id uuid PRIMARY KEY);
         CREATE TABLE app_sentinel (value text NOT NULL);
         INSERT INTO app_sentinel VALUES ('keep');",
    )
    .execute(&pool)
    .await
    .unwrap();
    (pool, store)
}

fn record_effect<'scope>(
    input: Input,
    scope: &'scope mut raddle_postgres::Scope<'static>,
) -> raddle_postgres::HandlerFuture<'scope> {
    Box::pin(async move {
        sqlx::query("INSERT INTO app_effects VALUES ($1)")
            .bind(input.0)
            .execute(scope.connection())
            .await
            .unwrap();
        Ok(())
    })
}

async fn deliver(store: &Store, deduplicated: bool) -> (Uuid, Uuid, Uuid) {
    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    if deduplicated {
        worker
            .handle_deduplicated::<Input, _>(
                ROUTE,
                Codecs::default(),
                Duration::from_secs(300),
                record_effect,
            )
            .unwrap();
    } else {
        worker
            .handle::<Input, _>(ROUTE, Codecs::default(), record_effect)
            .unwrap();
    }
    let id = Uuid::new_v4();
    let envelope = Envelope::encode(&Input(id))
        .unwrap()
        .with_header("deduplication-id".into(), LOGICAL_ID.into())
        .unwrap();
    let mut scope = store.begin().await.unwrap();
    let now = Utc::now();
    let job = scope
        .stage(
            "reset-test",
            TENANT,
            &envelope,
            &[Delivery::new(DeliveryKind::Local, ROUTE, now)],
        )
        .await
        .unwrap()[0];
    scope.commit(now).await.unwrap();
    assert_eq!(worker.run_once(1).await.unwrap(), 1);
    assert_eq!(
        store.inspect(TENANT, job).await.unwrap().unwrap().status,
        JobStatus::Completed
    );
    (job, envelope.id(), id)
}

async fn ran(pool: &PgPool, id: Uuid) -> bool {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM app_effects WHERE id=$1)")
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap()
}

fn rebuild(pool: &PgPool, database: &str, mode_options: &[&str]) {
    let output = Command::new(env!("CARGO_BIN_EXE_raddle-admin"))
        .env_remove("DATABASE_URL")
        .env(
            "RADDLE_REBUILD_DATABASE_URL",
            pool.connect_options().to_url_lossy().to_string(),
        )
        .args(["storage", "rebuild", database, "selected_store"])
        .args(mode_options)
        .arg("--confirm-rebuild")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[sqlx::test(migrations = false)]
#[ignore = "requires a fresh disposable PostgreSQL database"]
async fn selected_reset_clears_the_active_logical_mode_only(pool: PgPool) {
    sqlx::raw_sql("CREATE SCHEMA selected_store; CREATE SCHEMA other_store;")
        .execute(&pool)
        .await
        .unwrap();
    let (selected_pool, selected) = store_in(&pool, "selected_store").await;
    let (other_pool, other) = store_in(&pool, "other_store").await;
    let database = pool.connect_options().get_database().unwrap().to_owned();

    selected.enable_logical_deduplication().await.unwrap();
    other.enable_logical_deduplication().await.unwrap();
    let selected_first = deliver(&selected, true).await;
    let other_first = deliver(&other, true).await;
    assert!(ran(&selected_pool, selected_first.2).await);
    assert!(ran(&other_pool, other_first.2).await);

    let migrations = "SELECT version, checksum FROM _sqlx_migrations ORDER BY version";
    let versions: Vec<(i64, Vec<u8>)> = sqlx::query_as(migrations)
        .fetch_all(&selected_pool)
        .await
        .unwrap();
    rebuild(
        &pool,
        &database,
        &["--logical-deduplication-mode", "disabled"],
    );
    assert!(
        selected
            .inspect(TENANT, selected_first.0)
            .await
            .unwrap()
            .is_none()
    );
    let ordinary = deliver(&selected, false).await;
    assert!(ran(&selected_pool, ordinary.2).await);
    let reenrolled = deliver(&selected, true).await;
    assert_ne!(selected_first.0, reenrolled.0);
    assert_ne!(selected_first.1, reenrolled.1);
    assert!(!ran(&selected_pool, reenrolled.2).await);
    println!(
        "disabled CLI rebuild cleared the original job; an ordinary handler ran and re-enrollment suppressed a fresh physical job"
    );

    // No option means hash. This time reset frees the same logical key.
    rebuild(&pool, &database, &[]);
    assert!(
        selected
            .inspect(TENANT, reenrolled.0)
            .await
            .unwrap()
            .is_none()
    );
    let hash_after = deliver(&selected, true).await;
    assert_ne!(reenrolled.0, hash_after.0);
    assert_ne!(reenrolled.1, hash_after.1);
    let hash_reran = ran(&selected_pool, hash_after.2).await;

    let string = selected
        .clone()
        .with_logical_deduplication_mode(LogicalDeduplicationMode::CompareByString);
    string.enable_logical_deduplication().await.unwrap();
    let string_first = deliver(&string, true).await;
    assert!(ran(&selected_pool, string_first.2).await);
    string.clear_envelope_storage(&database).await.unwrap();
    assert!(
        string
            .inspect(TENANT, string_first.0)
            .await
            .unwrap()
            .is_none()
    );
    let string_after = deliver(&string, true).await;
    assert_ne!(string_first.0, string_after.0);
    assert_ne!(string_first.1, string_after.1);
    let string_reran = ran(&selected_pool, string_after.2).await;
    rebuild(
        &pool,
        &database,
        &["--logical-deduplication-mode", "string"],
    );
    let cli_string_after = deliver(&string, true).await;
    assert_ne!(string_after.0, cli_string_after.0);
    assert_ne!(string_after.1, cli_string_after.1);
    let cli_string_reran = ran(&selected_pool, cli_string_after.2).await;
    let inactive_hash_reran = ran(&selected_pool, deliver(&selected, true).await.2).await;
    assert!(
        other
            .inspect(TENANT, other_first.0)
            .await
            .unwrap()
            .is_some()
    );
    let other_after = deliver(&other, true).await;
    assert_ne!(other_first.0, other_after.0);
    assert_ne!(other_first.1, other_after.1);
    let other_reran = ran(&other_pool, other_after.2).await;

    assert!(ran(&selected_pool, selected_first.2).await);
    assert!(ran(&other_pool, other_first.2).await);
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT value FROM app_sentinel")
            .fetch_one(&selected_pool)
            .await
            .unwrap(),
        "keep"
    );
    let after_versions: Vec<(i64, Vec<u8>)> = sqlx::query_as(migrations)
        .fetch_all(&selected_pool)
        .await
        .unwrap();
    assert_eq!(after_versions, versions);
    println!(
        "handler reran: CLI/hash={hash_reran}, clear/string={string_reran}, CLI/string={cli_string_reran}, inactive hash={inactive_hash_reran}, other store={other_reran}; physical UUIDs differ, app data and migration checksums intact"
    );
    assert_eq!(
        (
            hash_reran,
            string_reran,
            cli_string_reran,
            inactive_hash_reran,
            other_reran
        ),
        (true, true, true, false, false)
    );
}
