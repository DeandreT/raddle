//! Exercise the compiled CLI against an isolated migrated database.
#![allow(clippy::unwrap_used)]

use std::process::{Command, Output};

use chrono::Utc;
use raddle_postgres::Store;
use sqlx::{ConnectOptions, PgPool};

fn cli(pool: &PgPool, args: &[&str]) -> Output {
    let url = pool.connect_options().to_url_lossy().to_string();
    Command::new(env!("CARGO_BIN_EXE_raddle-admin"))
        .args(args)
        .env("DATABASE_URL", url)
        .output()
        .unwrap()
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn archive_commands_are_confirmed_scoped_and_payload_free(pool: PgPool) {
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    let id = uuid::Uuid::new_v4();
    let message = uuid::Uuid::new_v4();
    let now = Utc::now();
    let bytes = serde_json::to_vec(&serde_json::json!({
        "id": message, "contract": "orders.failed", "version": 1, "created_at": now,
        "correlation_id": null, "causation_id": null, "headers": {},
        "payload": "private-fixture-payload"
    }))
    .unwrap();
    sqlx::query(
        "INSERT INTO raddle_jobs(id,source,tenant,destination,kind,message_id,envelope,fingerprint,
         available_at,status,last_error,max_attempts)
         VALUES($1,'ops','tenant','orders','local',$2,$3,$4,$5,'dead','declined',8)",
    )
    .bind(id)
    .bind(message)
    .bind(bytes)
    .bind(vec![0u8; 32])
    .bind(now)
    .execute(&pool)
    .await
    .unwrap();
    let run = |args: &[&str]| -> serde_json::Value {
        let output = cli(&pool, args);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(!String::from_utf8_lossy(&output.stdout).contains("private-fixture-payload"));
        serde_json::from_slice(&output.stdout).unwrap()
    };
    assert!(
        !cli(
            &pool,
            &["archive", "tenant", "declined", "operator", "reason"]
        )
        .status
        .success()
    );
    assert_eq!(
        run(&[
            "archive",
            "other",
            "declined",
            "operator",
            "reason",
            "--confirm-archive"
        ])["result"]["changed"],
        0
    );
    let archive = [
        "archive",
        "tenant",
        "declined",
        "operator",
        "retire temporarily",
        "--confirm-archive",
    ];
    assert_eq!(run(&archive)["result"]["changed"], 1);
    assert_eq!(run(&["failure-summary", "tenant"])["matched"], 0);
    let archived = run(&["archived-summary", "tenant"]);
    assert_eq!(archived["targets"][0]["id"], id.to_string());
    assert!(archived["targets"][0]["archived_at"].is_string());
    assert_eq!(
        run(&[
            "restore",
            "tenant",
            "declined",
            "operator",
            "restore",
            "--confirm-restore"
        ])["result"]["changed"],
        1
    );
    assert_eq!(run(&["failure-summary", "tenant"])["matched"], 1);
    assert_eq!(run(&archive)["result"]["changed"], 1);
    let cutoff = (Utc::now() + chrono::TimeDelta::days(1)).to_rfc3339();
    assert_eq!(
        run(&[
            "expire-archives",
            "tenant",
            &cutoff,
            "1",
            "operator",
            "retention",
            "--confirm-expire-archives"
        ])["expired"],
        1
    );
    assert_eq!(run(&["archived-summary", "tenant"])["matched"], 0);
    assert_eq!(
        run(&["inspect", "tenant", &id.to_string()])["status"],
        "discarded"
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
    let output = cli(&pool, &["failures", "other", &id.to_string()]);
    assert!(output.status.success());
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap()["items"],
        serde_json::json!([]),
    );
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
    let output = cli(&pool, &["failures", "tenant", &id.to_string(), "0"]);
    assert!(output.status.success());
    assert!(!String::from_utf8_lossy(&output.stdout).contains("private"));
    let data = serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap();
    assert_eq!(data["items"][0]["job_id"], id.to_string());
    assert_eq!(data["items"][0]["failure_group"], "unclassified");
    assert!(data["next_after"].is_null());
    // No current dead job remains after replay; summaries and retained history
    // answer different questions. Both commands are read-only.
    let output = cli(&pool, &["failure-summary", "tenant"]);
    assert!(output.status.success());
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap()["matched"],
        0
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
