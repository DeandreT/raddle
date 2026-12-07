//! Exercise the compiled CLI against isolated PostgreSQL databases.
#![allow(clippy::unwrap_used)]

use std::borrow::Cow;
use std::process::{Command, Output};
use std::time::Duration;

use chrono::Utc;
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_postgres::{
    DeadLetterAction, DeadLetterHistoryQuery, DeadLetterSelection, Delivery, DeliveryKind,
    FailureDisposition, JobStatus, RetryPolicy, Store, Worker,
};
use serde::{Deserialize, Serialize};
use sqlx::postgres::PgPoolOptions;
use sqlx::{ConnectOptions, PgPool};
use uuid::Uuid;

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

async fn populated_predecessor(pool: &PgPool, incoming: i64) -> Vec<(i64, Vec<u8>)> {
    let mut predecessor = sqlx::migrate!("../postgres/migrations");
    let checksum = predecessor
        .iter()
        .find(|migration| {
            migration.version == incoming && !migration.migration_type.is_down_migration()
        })
        .unwrap()
        .checksum
        .to_vec();
    predecessor.migrations = Cow::Owned(
        predecessor
            .iter()
            .filter(|migration| migration.version != incoming)
            .cloned()
            .collect(),
    );
    predecessor.run(pool).await.unwrap();
    let mut expected = installed_migrations(pool).await;
    assert!(expected.iter().all(|(version, _)| *version != incoming));
    assert!(
        expected
            .iter()
            .any(|(version, _)| *version == 20261204010000)
    );
    expected.push((incoming, checksum));
    expected.sort_by_key(|(version, _)| *version);
    expected
}

async fn installed_migrations(pool: &PgPool) -> Vec<(i64, Vec<u8>)> {
    sqlx::query_as("SELECT version,checksum FROM _sqlx_migrations ORDER BY version")
        .fetch_all(pool)
        .await
        .unwrap()
}

fn json_command(pool: &PgPool, args: &[&str]) -> serde_json::Value {
    let output = cli(pool, args);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

async fn reject_next(store: &Store, destination: &str, now: chrono::DateTime<Utc>) -> Uuid {
    let claim = store
        .claim_for(
            DeliveryKind::Local,
            destination,
            1,
            Duration::from_secs(30),
            now,
        )
        .await
        .unwrap()
        .pop()
        .unwrap();
    store
        .fail(
            &claim,
            FailureDisposition::Reject,
            RetryPolicy::default(),
            "invalid-order",
            now,
        )
        .await
        .unwrap();
    claim.id()
}

async fn stage_dead_letter(
    store: &Store,
    tenant: &str,
    destination: &str,
    envelope: &Envelope,
) -> Uuid {
    let now = Utc::now();
    let mut scope = store.begin().await.unwrap();
    let id = scope
        .stage(
            "operations",
            tenant,
            envelope,
            &[Delivery::new(DeliveryKind::Local, destination, now)],
        )
        .await
        .unwrap()[0];
    scope.commit(now).await.unwrap();
    assert_eq!(reject_next(store, destination, now).await, id);
    id
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn populated_upgrade_keeps_history_and_retires_only_a_confirmed_current_episode(
    pool: PgPool,
) {
    const HISTORY: i64 = 20261203070000;
    let expected = populated_predecessor(&pool, HISTORY).await;
    let store = Store::new(pool.clone());
    let envelope = Envelope::encode(&Message(7)).unwrap();
    let neighbor = stage_dead_letter(&store, "other", "neighbor", &envelope).await;
    let custody = |id| {
        sqlx::query_as::<_, (String, Vec<u8>, Vec<u8>, Option<Vec<u8>>)>(
            "SELECT status,envelope,fingerprint,admitted_envelope FROM raddle_jobs WHERE id=$1",
        )
        .bind(id)
        .fetch_one(&pool)
    };
    let neighbor_before = custody(neighbor).await.unwrap();
    assert_eq!(
        json_command(&pool, &["setup", "--confirm-setup"])["schema"],
        "ready"
    );
    assert_eq!(installed_migrations(&pool).await, expected);
    assert_eq!(
        json_command(&pool, &["failures", "other", &neighbor.to_string()])["items"],
        serde_json::json!([])
    );

    let job = stage_dead_letter(&store, "tenant", "inbox", &envelope).await;
    let filter = DeadLetterSelection {
        message_ids: &[envelope.id()],
        failure_group: Some("invalid-order"),
        ..DeadLetterSelection::default()
    };
    let preview = store
        .summarize_dead_letters("tenant", &filter)
        .await
        .unwrap();
    assert_eq!(preview.job_ids().collect::<Vec<_>>(), [job]);
    assert_eq!(
        json_command(&pool, &["failure-summary", "tenant"])["matched"],
        1
    );
    let now = Utc::now();
    let unfiltered = store
        .summarize_dead_letters("tenant", &DeadLetterSelection::default())
        .await
        .unwrap();
    assert!(
        unfiltered
            .apply(
                "tenant",
                DeadLetterAction::Discard,
                "operator",
                "retire",
                now
            )
            .await
            .is_err()
    );
    assert!(
        preview
            .apply(
                "other",
                DeadLetterAction::Discard,
                "operator",
                "retire",
                now
            )
            .await
            .is_err()
    );
    let replayed = preview
        .apply("tenant", DeadLetterAction::Replay, "operator", "retry", now)
        .await
        .unwrap();
    assert_eq!((replayed.changed, replayed.unchanged), (1, 0));
    assert_eq!(reject_next(&store, "inbox", now).await, job);
    let stale = preview
        .apply(
            "tenant",
            DeadLetterAction::Discard,
            "operator",
            "stale",
            now,
        )
        .await
        .unwrap();
    assert_eq!((stale.changed, stale.unchanged), (0, 1));
    let before_discard = custody(job).await.unwrap();
    let retired = store
        .summarize_dead_letters("tenant", &filter)
        .await
        .unwrap()
        .apply(
            "tenant",
            DeadLetterAction::Discard,
            "operator",
            "retire",
            now,
        )
        .await
        .unwrap();
    assert_eq!((retired.changed, retired.unchanged), (1, 0));
    let audits: (i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM raddle_replay_audit WHERE job_id=$1),
                (SELECT count(*) FROM raddle_discard_audit WHERE job_id=$1 AND reason='retire')",
    )
    .bind(job)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(audits, (1, 1));
    assert_eq!(
        custody(job).await.unwrap(),
        (
            "discarded".into(),
            before_discard.1,
            before_discard.2,
            before_discard.3
        )
    );
    assert_eq!(custody(neighbor).await.unwrap(), neighbor_before);

    let mut history = DeadLetterHistoryQuery {
        after: 0,
        limit: 1,
        job_id: Some(job),
        failure_group: Some("invalid-order"),
    };
    let first = store.dead_letter_history("tenant", &history).await.unwrap();
    assert_eq!(first.items[0].message_id, envelope.id());
    history.after = first.next_after.unwrap();
    let second = store.dead_letter_history("tenant", &history).await.unwrap();
    assert_eq!(second.items[0].job_id, job);
    assert!(second.items[0].sequence > first.items[0].sequence && second.next_after.is_none());
    let job_id = job.to_string();
    let cli_history = json_command(&pool, &["failures", "tenant", &job_id, "0"]);
    assert_eq!(cli_history["items"].as_array().unwrap().len(), 2);
    assert!(cli_history["items"][0].get("envelope").is_none());
    assert_eq!(
        json_command(&pool, &["failures", "other", &job_id])["items"],
        serde_json::json!([])
    );
    eprintln!(
        "history upgrade preserved {} installed SQLx checksums; added only {HISTORY}",
        expected.len() - 1
    );
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn populated_archive_upgrade_keeps_history_and_retires_one_confirmed_archive(pool: PgPool) {
    const ARCHIVE: i64 = 20261203075000;
    let expected = populated_predecessor(&pool, ARCHIVE).await;
    assert!(
        expected
            .iter()
            .any(|(version, _)| *version == 20261203070000)
    );
    let store = Store::new(pool.clone());
    let envelope = Envelope::encode(&Message(12)).unwrap();
    let target = stage_dead_letter(&store, "tenant", "target", &envelope).await;
    let later = stage_dead_letter(&store, "tenant", "later", &envelope).await;
    let neighbor = stage_dead_letter(&store, "other", "neighbor", &envelope).await;

    type ArchiveCustody = (
        String,
        Option<chrono::DateTime<Utc>>,
        Vec<u8>,
        Vec<u8>,
        Option<Vec<u8>>,
    );
    let custody = |id| {
        sqlx::query_as::<_, ArchiveCustody>(
            "SELECT status,archived_at,envelope,fingerprint,admitted_envelope
             FROM raddle_jobs WHERE id=$1",
        )
        .bind(id)
        .fetch_one(&pool)
    };

    assert_eq!(
        json_command(&pool, &["setup", "--confirm-setup"])["schema"],
        "ready"
    );
    assert_eq!(installed_migrations(&pool).await, expected);
    let original = custody(target).await.unwrap();
    let neighbor_before = custody(neighbor).await.unwrap();
    assert!(original.1.is_none() && neighbor_before.1.is_none());
    assert_eq!(original.2, envelope.to_vec().unwrap());
    let target_id = target.to_string();
    let history = json_command(&pool, &["failures", "tenant", &target_id]);
    assert_eq!(history["items"].as_array().unwrap().len(), 1);
    let stale = store
        .summarize_dead_letters(
            "tenant",
            &DeadLetterSelection {
                destination: Some("target"),
                ..DeadLetterSelection::default()
            },
        )
        .await
        .unwrap();
    let archive = [
        "archive",
        "tenant",
        "invalid-order",
        "operator",
        "hold",
        "--confirm-archive",
    ];
    assert_eq!(cli(&pool, &archive[..5]).status.code(), Some(2));
    assert_eq!(custody(target).await.unwrap(), original);
    assert_eq!(json_command(&pool, &archive)["result"]["changed"], 2);
    assert_eq!(store.statistics("tenant").await.unwrap().dead, 0);
    assert_eq!(
        json_command(&pool, &["archived-summary", "tenant"])["matched"],
        2
    );
    assert_eq!(
        json_command(&pool, &["archived-summary", "other"])["matched"],
        0
    );
    assert!(
        !store
            .replay_dead_letter_bounded("tenant", target, "operator", "retry", Utc::now())
            .await
            .unwrap()
    );
    assert!(
        !store
            .edit_and_replay_dead_letter(
                "tenant",
                target,
                serde_json::json!(13),
                "operator",
                "correct",
                Utc::now(),
            )
            .await
            .unwrap()
    );

    let restore = [
        "restore",
        "tenant",
        "invalid-order",
        "operator",
        "retry",
        "--confirm-restore",
    ];
    assert_eq!(cli(&pool, &restore[..5]).status.code(), Some(2));
    assert_eq!(json_command(&pool, &restore)["result"]["changed"], 2);
    assert_eq!(custody(target).await.unwrap(), original);
    let replayed = stale
        .apply(
            "tenant",
            DeadLetterAction::Replay,
            "operator",
            "stale",
            Utc::now(),
        )
        .await
        .unwrap();
    assert_eq!((replayed.changed, replayed.unchanged), (0, 1));
    assert_eq!(json_command(&pool, &archive)["result"]["changed"], 2);
    let archived_at = custody(target).await.unwrap().1.unwrap();
    let cutoff = archived_at.to_rfc3339();
    let future = (archived_at + chrono::TimeDelta::minutes(1)).to_rfc3339();
    let expire = |before| {
        [
            "expire-archives",
            "tenant",
            before,
            "1",
            "operator",
            "retire",
            "--confirm-expire-archives",
        ]
    };
    assert_eq!(cli(&pool, &expire(&future)[..6]).status.code(), Some(2));
    assert_eq!(json_command(&pool, &expire(&cutoff))["expired"], 0);
    assert_eq!(json_command(&pool, &expire(&future))["expired"], 1);
    assert_eq!(
        custody(target).await.unwrap(),
        ("discarded".into(), None, original.2, original.3, original.4)
    );
    assert!(custody(later).await.unwrap().1.is_some());
    assert_eq!(custody(neighbor).await.unwrap(), neighbor_before);
    assert_eq!(
        json_command(&pool, &["failures", "tenant", &target_id]),
        history
    );
    let actions: Vec<String> = sqlx::query_scalar(
        "SELECT action FROM raddle_dead_letter_archive_audit WHERE job_id=$1 ORDER BY id",
    )
    .bind(target)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(actions, ["archive", "restore", "archive", "expire"]);
    eprintln!(
        "archive upgrade preserved {} installed SQLx checksums and failure history; added only {ARCHIVE}",
        expected.len() - 1
    );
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
