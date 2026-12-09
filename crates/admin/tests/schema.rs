//! Exercise the real CLI against owned catalogs and offline migration sources.
#![allow(clippy::unwrap_used)]

use std::process::{Command, Output};

use serde_json::Value;
use sqlx::mysql::{MySqlConnectOptions, MySqlPoolOptions};
use sqlx::postgres::PgPool;
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{ConnectOptions, Connection, SqliteConnection};

fn cli(args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_raddle-admin"));
    command
        .args(["storage", "schema"])
        .args(args)
        .env_remove("DATABASE_URL")
        .env_remove("RADDLE_MARIADB_DATABASE_URL");
    command
}

fn report(output: Output, expected_status: i32) -> Value {
    assert_eq!(
        output.status.code(),
        Some(expected_status),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

#[test]
fn exports_ordered_forward_migrations_without_a_connection() {
    for provider in ["postgres", "sqlite", "mariadb"] {
        let value = report(cli(&["export", provider]).output().unwrap(), 0);
        assert_eq!(value["provider"], provider);
        let migrations = value["migrations"].as_array().unwrap();
        assert!(!migrations.is_empty());
        assert!(migrations.windows(2).all(|rows| {
            rows[0]["version"].as_i64().unwrap() < rows[1]["version"].as_i64().unwrap()
        }));
        for migration in migrations {
            assert!(!migration["sql"].as_str().unwrap().is_empty());
            let checksum = migration["sha384"].as_str().unwrap();
            assert_eq!(checksum.len(), 96);
            assert!(checksum.bytes().all(|byte| byte.is_ascii_hexdigit()));
        }
    }
}

#[tokio::test]
async fn sqlite_compares_shape_in_place_without_creating_missing_files() {
    let scratch = tempfile::tempdir().unwrap();
    let file = scratch.path().join("fixture.sqlite");
    let path = file.to_str().unwrap();
    assert_eq!(
        cli(&["shape", "sqlite", path])
            .output()
            .unwrap()
            .status
            .code(),
        Some(1)
    );
    assert!(!file.exists());

    let mut database = SqliteConnection::connect_with(
        &SqliteConnectOptions::new()
            .filename(&file)
            .create_if_missing(true),
    )
    .await
    .unwrap();
    let empty = report(cli(&["shape", "sqlite", path]).output().unwrap(), 0);
    assert!(empty["entries"].as_array().unwrap().is_empty());
    sqlx::raw_sql(
        "CREATE TABLE raddle_fixture(id INTEGER PRIMARY KEY);
         CREATE INDEX raddle_fixture_index ON raddle_fixture(id);
         CREATE TABLE unrelated(payload TEXT);
         INSERT INTO unrelated VALUES ('must-not-leak');",
    )
    .execute(&mut database)
    .await
    .unwrap();

    let expected = scratch.path().join("expected.json");
    let shape = report(cli(&["shape", "sqlite", path]).output().unwrap(), 0);
    assert_eq!(shape["entries"].as_array().unwrap().len(), 2);
    assert!(!shape.to_string().contains("must-not-leak"));
    std::fs::write(&expected, serde_json::to_vec(&shape).unwrap()).unwrap();
    let diff = || {
        cli(&["diff", "sqlite", path, expected.to_str().unwrap()])
            .output()
            .unwrap()
    };
    assert_eq!(report(diff(), 0)["matches"], true);

    sqlx::raw_sql(
        "ALTER TABLE raddle_fixture ADD COLUMN note TEXT NOT NULL DEFAULT '';
         DROP INDEX raddle_fixture_index;
         CREATE INDEX raddle_new_index ON raddle_fixture(note);",
    )
    .execute(&mut database)
    .await
    .unwrap();
    let changed = report(diff(), 3);
    assert_eq!(changed["matches"], false);
    assert_eq!(changed["added"][0]["name"], "raddle_new_index");
    assert_eq!(changed["missing"][0]["name"], "raddle_fixture_index");
    assert_eq!(changed["changed"][0]["actual"]["name"], "raddle_fixture");
}

#[sqlx::test(migrations = false)]
#[ignore = "requires task-owned disposable PostgreSQL via DATABASE_URL"]
async fn postgres_reads_only_the_explicit_catalog_schema(pool: PgPool) {
    sqlx::raw_sql(
        "CREATE SCHEMA selected;
         CREATE TABLE selected.raddle_fixture(id integer PRIMARY KEY, value text NOT NULL);
         CREATE INDEX fixture_value ON selected.raddle_fixture(value);
         CREATE TABLE selected.application(value text);
         CREATE TABLE public.raddle_neighbor(value text);",
    )
    .execute(&pool)
    .await
    .unwrap();
    let url = pool.connect_options().to_url_lossy().to_string();
    let inspect = |schema| {
        cli(&["shape", "postgres", schema])
            .env("DATABASE_URL", &url)
            .output()
            .unwrap()
    };
    let shape = report(inspect("selected"), 0);
    let entries = shape["entries"].as_array().unwrap();
    assert!(
        entries
            .iter()
            .all(|entry| entry["table_name"] == "raddle_fixture")
    );
    assert!(
        entries
            .iter()
            .any(|entry| entry["kind"] == "index" && entry["name"] == "fixture_value")
    );
    assert!(entries.iter().any(|entry| entry["kind"] == "constraint"));
    assert_eq!(inspect("missing").status.code(), Some(1));
}

#[tokio::test]
#[ignore = "requires the task-owned offline-seed MariaDB harness"]
async fn mariadb_reports_structure_without_row_counts_or_next_identity() {
    let socket = std::env::var("RADDLE_MARIADB_SOCKET").unwrap();
    assert!(
        socket.starts_with("/tmp/opencode/raddle-storage-maria.") && socket.ends_with("/m.sock")
    );
    let database = format!("raddle_admin_{}", uuid::Uuid::new_v4().simple());
    let account = std::env::var("USER").unwrap();
    let options = MySqlConnectOptions::new().username(&account).socket(socket);
    let mut server = sqlx::MySqlConnection::connect_with(&options).await.unwrap();
    sqlx::query(&format!("CREATE DATABASE {database}"))
        .execute(&mut server)
        .await
        .unwrap();
    let options = options.database(&database);
    let pool = MySqlPoolOptions::new()
        .max_connections(1)
        .connect_with(options.clone())
        .await
        .unwrap();
    sqlx::raw_sql(
        "CREATE TABLE raddle_parent(id BIGINT AUTO_INCREMENT PRIMARY KEY, value INT CHECK(value>=0));
         CREATE TABLE raddle_child(id BIGINT PRIMARY KEY,
             parent_id BIGINT REFERENCES raddle_parent(id));
         CREATE TABLE unrelated(value TEXT);",
    )
    .execute(&pool)
    .await
    .unwrap();
    let url = options.to_url_lossy().to_string();
    let inspect = |database| {
        cli(&["shape", "mariadb", database])
            .env("RADDLE_MARIADB_DATABASE_URL", &url)
            .output()
            .unwrap()
    };
    let shape = report(inspect(&database), 0);
    let entries = shape["entries"].as_array().unwrap();
    assert!(
        entries
            .iter()
            .all(|entry| entry["table_name"].as_str().unwrap().starts_with("raddle_"))
    );
    assert!(entries.iter().any(|entry| entry["kind"] == "check"));
    assert!(entries.iter().any(|entry| entry["kind"] == "foreign-key"));
    sqlx::query("INSERT INTO raddle_parent(value) VALUES(1)")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(report(inspect(&database), 0), shape);
    assert_eq!(inspect("wrong_database").status.code(), Some(1));
}
