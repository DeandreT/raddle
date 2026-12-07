//! Exercise the compiled CLI against isolated PostgreSQL databases.
#![allow(clippy::unwrap_used)]

use std::process::{Command, Output};

use chrono::Utc;
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_postgres::{Delivery, DeliveryKind, JobStatus, RetryPolicy, Store, Worker};
use serde::{Deserialize, Serialize};
use sqlx::postgres::PgPoolOptions;
use sqlx::{ConnectOptions, PgPool};

fn cli(pool: &PgPool, args: &[&str]) -> Output {
    let url = pool.connect_options().to_url_lossy().to_string();
    Command::new(env!("CARGO_BIN_EXE_raddle-admin"))
        .args(args)
        .env("DATABASE_URL", url)
        .output()
        .unwrap()
}

#[test]
fn check_requires_the_configured_database_and_setup_confirmation_precedes_connection() {
    let invoke = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_raddle-admin"))
            .args(args)
            .env_remove("DATABASE_URL")
            .output()
            .unwrap()
    };
    let check = invoke(&["check"]);
    assert!(!check.status.success());
    assert_eq!(
        String::from_utf8(check.stderr).unwrap().trim(),
        "DATABASE_URL is required"
    );
    let setup = invoke(&["setup"]);
    assert_eq!(setup.status.code(), Some(2));
    assert!(
        String::from_utf8(setup.stderr)
            .unwrap()
            .contains("setup --confirm-setup")
    );
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn explicit_setup_migrates_only_the_configured_database(pool: PgPool) {
    sqlx::query("CREATE TABLE unrelated_fixture (value int);")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO unrelated_fixture VALUES (27)")
        .execute(&pool)
        .await
        .unwrap();

    let output = cli(&pool, &["check"]);
    assert!(!output.status.success());
    assert_eq!(
        String::from_utf8(output.stderr).unwrap().trim(),
        "schema unavailable"
    );
    assert_eq!(cli(&pool, &["setup"]).status.code(), Some(2));
    assert!(
        !sqlx::query_scalar::<_, bool>("SELECT to_regclass('_sqlx_migrations') IS NOT NULL")
            .fetch_one(&pool)
            .await
            .unwrap()
    );

    for _ in 0..2 {
        let setup = cli(&pool, &["setup", "--confirm-setup"]);
        assert!(
            setup.status.success(),
            "{}",
            String::from_utf8_lossy(&setup.stderr)
        );
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&setup.stdout).unwrap()["schema"],
            "ready"
        );
    }
    let check = cli(&pool, &["check"]);
    assert!(check.status.success());
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&check.stdout).unwrap()["read_only"],
        true
    );
    assert_eq!(
        sqlx::query_scalar::<_, i32>("SELECT value FROM unrelated_fixture")
            .fetch_one(&pool)
            .await
            .unwrap(),
        27
    );
}

#[sqlx::test]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn diagnostics_are_read_only_and_replay_is_explicit_audited_and_scoped(pool: PgPool) {
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    let output = cli(&pool, &["check"]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap()["database"],
        "available"
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap()["read_only"],
        true
    );
    let output = cli(&pool, &["stats", "tenant"]);
    assert!(output.status.success());
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap()["ready"],
        0
    );
    let id = uuid::Uuid::new_v4();
    // Sanitized quarantine fixture: operational commands must never load its bytes.
    let envelope = r#"{"private":"not-readable-by-cli"}"#;
    sqlx::query("INSERT INTO raddle_jobs(id,source,tenant,destination,kind,message_id,envelope,fingerprint,available_at,status,max_attempts) VALUES($1,'ops','tenant','handler','local',$2,$3,$4,$5,'dead',8)")
        .bind(id).bind(uuid::Uuid::new_v4()).bind(envelope.as_bytes()).bind(vec![0u8;32]).bind(Utc::now()).execute(&pool).await.unwrap();
    let output = cli(&pool, &["inspect", "tenant", &id.to_string()]);
    assert!(output.status.success());
    assert!(!String::from_utf8_lossy(&output.stdout).contains("private"));
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_replay_audit")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    assert!(
        !cli(
            &pool,
            &["replay", "tenant", &id.to_string(), "operator", "reason"]
        )
        .status
        .success()
    );
    assert!(
        !cli(
            &pool,
            &[
                "replay",
                "other",
                &id.to_string(),
                "operator",
                "reason",
                "--confirm-replay"
            ]
        )
        .status
        .success()
    );
    assert!(
        cli(
            &pool,
            &[
                "replay",
                "tenant",
                &id.to_string(),
                "operator",
                "reason",
                "--confirm-replay"
            ]
        )
        .status
        .success()
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM raddle_replay_audit WHERE actor='operator' AND reason='reason'"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        1
    );
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT status FROM raddle_jobs WHERE id=$1")
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap(),
        "ready"
    );
    assert!(
        !cli(
            &pool,
            &[
                "replay",
                "tenant",
                &id.to_string(),
                "operator",
                "reason",
                "--confirm-replay"
            ]
        )
        .status
        .success()
    );
}

#[derive(Deserialize, Serialize)]
struct Message(u32);

impl WireMessage for Message {
    const NAME: &'static str = "admin.rebuild-witness";
    const VERSION: u32 = 1;
}

#[sqlx::test(migrations = false)]
#[ignore = "requires a fresh disposable PostgreSQL database"]
async fn rebuild_migrates_legacy_storage_then_clears_it_and_workers_resume(pool: PgPool) {
    sqlx::raw_sql(
        r#"CREATE SCHEMA "Legacy Store";
           CREATE TABLE public.app_sentinel (value text NOT NULL);
           INSERT INTO public.app_sentinel VALUES ('app-owned');"#,
    )
    .execute(&pool)
    .await
    .unwrap();
    let schema = "Legacy Store";
    let selected = PgPoolOptions::new()
        .max_connections(1)
        .after_connect(|connection, _| {
            Box::pin(async move {
                sqlx::query(r#"SET search_path TO "Legacy Store""#)
                    .execute(connection)
                    .await?;
                Ok(())
            })
        })
        .connect_with(pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    let mut initial = sqlx::migrate!("../postgres/migrations");
    let all_versions: Vec<_> = initial.iter().map(|migration| migration.version).collect();
    initial.migrations = std::borrow::Cow::Owned(initial.iter().take(1).cloned().collect());
    initial.run(&selected).await.unwrap();
    let store = Store::new(selected.clone());
    let original = Envelope::encode(&Message(7)).unwrap();
    let now = Utc::now();
    let route = [Delivery::new(DeliveryKind::Local, "handler", now)];
    let mut scope = store.begin().await.unwrap();
    let old_id = scope
        .stage("ops", "tenant", &original, &route)
        .await
        .unwrap()[0];
    scope.commit(now).await.unwrap();

    let database = pool.connect_options().get_database().unwrap().to_owned();
    let url = pool.connect_options().to_url_lossy().to_string();
    let args = ["storage", "rebuild", &database, schema, "--confirm-rebuild"];
    let command = || {
        let mut command = Command::new(env!("CARGO_BIN_EXE_raddle-admin"));
        command.env("DATABASE_URL", &url);
        command.env_remove("RADDLE_REBUILD_DATABASE_URL");
        command
    };
    let no_confirmation = command()
        .env("RADDLE_REBUILD_DATABASE_URL", &url)
        .args(&args[..4])
        .output()
        .unwrap();
    assert_eq!(no_confirmation.status.code(), Some(2));
    let no_rebuild_url = command().args(args).output().unwrap();
    assert_eq!(no_rebuild_url.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&no_rebuild_url.stderr).trim(),
        "RADDLE_REBUILD_DATABASE_URL is required"
    );
    let wrong_schema = command()
        .env("RADDLE_REBUILD_DATABASE_URL", &url)
        .args([
            "storage",
            "rebuild",
            &database,
            "missing",
            "--confirm-rebuild",
        ])
        .output()
        .unwrap();
    assert_eq!(wrong_schema.status.code(), Some(1));

    let migration_versions = "SELECT version FROM _sqlx_migrations WHERE success ORDER BY version";
    assert_eq!(
        sqlx::query_scalar::<_, i64>(migration_versions)
            .fetch_all(&selected)
            .await
            .unwrap(),
        all_versions[..1]
    );
    assert_eq!(
        store
            .inspect("tenant", old_id)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Ready
    );
    let output = command()
        .env_remove("DATABASE_URL")
        .env("RADDLE_REBUILD_DATABASE_URL", &url)
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap(),
        serde_json::json!({"rebuilt":true,"database":database,"schema":schema})
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(migration_versions)
            .fetch_all(&selected)
            .await
            .unwrap(),
        all_versions
    );
    assert!(store.inspect("tenant", old_id).await.unwrap().is_none());
    assert!(
        sqlx::query_scalar::<_, bool>(
            "SELECT to_regclass('raddle_logical_deduplication_hashed') IS NULL
               AND to_regclass('raddle_logical_deduplication') IS NULL"
        )
        .fetch_one(&selected)
        .await
        .unwrap()
    );
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT value FROM public.app_sentinel")
            .fetch_one(&pool)
            .await
            .unwrap(),
        "app-owned"
    );
    assert!(
        sqlx::query_scalar::<_, bool>("SELECT to_regclass('public._sqlx_migrations') IS NULL")
            .fetch_one(&pool)
            .await
            .unwrap()
    );

    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    worker
        .handle::<Message, _>("handler", Codecs::default(), |message, _| {
            assert_eq!(message.0, 7);
            Box::pin(async { Ok(()) })
        })
        .unwrap();
    assert_eq!(worker.run_once(4).await.unwrap(), 0);
    let mut scope = store.begin().await.unwrap();
    let new_id = scope
        .stage("ops", "tenant", &original, &route)
        .await
        .unwrap()[0];
    scope.commit(Utc::now()).await.unwrap();
    assert_ne!(new_id, old_id);
    assert_eq!(worker.run_once(4).await.unwrap(), 1);
    let handled = store.inspect("tenant", new_id).await.unwrap().unwrap();
    assert_eq!(handled.status, JobStatus::Completed);
    assert_eq!(handled.attempts, 1);
    selected.close().await;
}
