//! Read-only, explicitly scoped storage catalogs and offline migration export.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::Read;
use std::str::FromStr;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::ConnectOptions;
use sqlx::migrate::Migration;
use sqlx::mysql::{MySqlConnectOptions, MySqlPoolOptions};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};

const FORMAT_VERSION: u32 = 1;
const ENTRY_LIMIT: usize = 4096;
const SNAPSHOT_LIMIT: u64 = 4 * 1024 * 1024;
const ACQUIRE_TIMEOUT: Duration = Duration::from_secs(2);
const SHAPE_UNAVAILABLE: &str = "storage schema shape unavailable";

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum Provider {
    Postgres,
    Sqlite,
    Mariadb,
}

impl Provider {
    fn parse(name: &str) -> Result<Self, &'static str> {
        match name {
            "postgres" => Ok(Self::Postgres),
            "sqlite" => Ok(Self::Sqlite),
            "mariadb" => Ok(Self::Mariadb),
            _ => Err("schema provider must be postgres, sqlite or mariadb"),
        }
    }

    fn migrations(self) -> &'static [Migration] {
        match self {
            Self::Postgres => raddle_postgres::Store::migration_catalog(),
            Self::Sqlite => raddle_sqlite::Store::migration_catalog(),
            Self::Mariadb => raddle_mysql::Store::migration_catalog(),
        }
    }

    async fn inspect(self, target: &str) -> Result<Snapshot, &'static str> {
        let mut entries = match self {
            Self::Postgres => postgres(target).await?,
            Self::Sqlite => sqlite(target).await?,
            Self::Mariadb => mariadb(target).await?,
        };
        validate_entries(&mut entries)?;
        Ok(Snapshot {
            version: FORMAT_VERSION,
            provider: self,
            entries,
        })
    }
}

#[derive(Debug, Eq, PartialEq)]
pub(super) enum Command {
    Shape(Provider, String),
    Diff {
        provider: Provider,
        target: String,
        expected: String,
    },
    Export(Provider),
}

impl Command {
    pub(super) fn parse(args: &[String]) -> Result<Self, &'static str> {
        match args {
            [action, provider, target] if action == "shape" => {
                let provider = Provider::parse(provider)?;
                validate_target(provider, target)?;
                Ok(Self::Shape(provider, target.clone()))
            }
            [action, provider, target, expected]
                if action == "diff" && super::bounded(expected, 4096) =>
            {
                let provider = Provider::parse(provider)?;
                validate_target(provider, target)?;
                Ok(Self::Diff {
                    provider,
                    target: target.clone(),
                    expected: expected.clone(),
                })
            }
            [action, provider] if action == "export" => {
                Ok(Self::Export(Provider::parse(provider)?))
            }
            _ => Err(super::USAGE),
        }
    }

    pub(super) async fn execute(self) -> Result<Value, &'static str> {
        match self {
            Self::Shape(provider, target) => {
                let snapshot = provider.inspect(&target).await?;
                let bytes = serde_json::to_vec(&snapshot).map_err(|_| SHAPE_UNAVAILABLE)?;
                if bytes.len() as u64 >= SNAPSHOT_LIMIT {
                    return Err("storage schema shape exceeds export size limit");
                }
                serde_json::from_slice(&bytes).map_err(|_| SHAPE_UNAVAILABLE)
            }
            Self::Diff {
                provider,
                target,
                expected,
            } => {
                let expected = read_expected(&expected, provider)?;
                let actual = provider.inspect(&target).await?;
                Ok(compare(&expected, &actual))
            }
            Self::Export(provider) => Ok(export(provider)),
        }
    }
}

fn validate_target(provider: Provider, target: &str) -> Result<(), &'static str> {
    let max = match provider {
        Provider::Postgres => 63,
        Provider::Mariadb => 64,
        Provider::Sqlite => 4096,
    };
    if !super::bounded(target, max) || (provider == Provider::Sqlite && target == ":memory:") {
        return Err("schema target must be an explicit schema, database or existing SQLite file");
    }
    Ok(())
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    version: u32,
    provider: Provider,
    entries: Vec<Entry>,
}

#[derive(Deserialize, Eq, PartialEq, Serialize, sqlx::FromRow)]
#[serde(deny_unknown_fields)]
struct Entry {
    table_name: String,
    kind: String,
    name: String,
    ordinal: i64,
    definition: Option<String>,
}

impl Entry {
    fn key(&self) -> (&str, &str, &str, i64) {
        (&self.table_name, &self.kind, &self.name, self.ordinal)
    }
}

fn validate_entries(entries: &mut [Entry]) -> Result<(), &'static str> {
    entries.sort_unstable_by(|a, b| a.key().cmp(&b.key()));
    if entries.len() > ENTRY_LIMIT
        || entries
            .windows(2)
            .any(|pair| pair[0].key() == pair[1].key())
    {
        return Err("storage schema shape has too many entries or duplicate identities");
    }
    Ok(())
}

fn read_expected(path: &str, provider: Provider) -> Result<Snapshot, &'static str> {
    const INVALID: &str = "invalid expected schema snapshot";
    if !std::fs::metadata(path).is_ok_and(|metadata| metadata.is_file()) {
        return Err(INVALID);
    }
    let mut bytes = Vec::new();
    File::open(path)
        .and_then(|file| file.take(SNAPSHOT_LIMIT + 1).read_to_end(&mut bytes))
        .map_err(|_| INVALID)?;
    if bytes.len() as u64 > SNAPSHOT_LIMIT {
        return Err(INVALID);
    }
    let mut snapshot: Snapshot = serde_json::from_slice(&bytes).map_err(|_| INVALID)?;
    if snapshot.provider != provider || snapshot.version != FORMAT_VERSION {
        return Err("expected schema snapshot has a different provider or format");
    }
    validate_entries(&mut snapshot.entries)?;
    Ok(snapshot)
}

fn compare(expected: &Snapshot, actual: &Snapshot) -> Value {
    let before: BTreeMap<_, _> = expected
        .entries
        .iter()
        .map(|entry| (entry.key(), entry))
        .collect();
    let after: BTreeMap<_, _> = actual
        .entries
        .iter()
        .map(|entry| (entry.key(), entry))
        .collect();
    let added: Vec<_> = after
        .iter()
        .filter_map(|(key, entry)| (!before.contains_key(key)).then_some(entry))
        .collect();
    let missing: Vec<_> = before
        .iter()
        .filter_map(|(key, entry)| (!after.contains_key(key)).then_some(entry))
        .collect();
    let changed: Vec<_> = before
        .iter()
        .filter_map(|(key, previous)| {
            let current = after.get(key)?;
            (previous != current).then(|| json!({"expected": previous, "actual": current}))
        })
        .collect();
    json!({
        "version": FORMAT_VERSION,
        "provider": actual.provider,
        "configured_objects_present": !actual.entries.is_empty(),
        "matches": added.is_empty() && missing.is_empty() && changed.is_empty(),
        "added": added,
        "missing": missing,
        "changed": changed,
    })
}

fn export(provider: Provider) -> Value {
    let migrations = provider.migrations();
    let entries: Vec<_> = migrations
        .iter()
        .filter(|migration| migration.migration_type.is_up_migration())
        .map(|migration| {
            let checksum: String = migration
                .checksum
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect();
            json!({
                "version": migration.version,
                "description": migration.description,
                "sha384": checksum,
                "sql": migration.sql,
                "no_transaction": migration.no_tx,
            })
        })
        .collect();
    json!({"version": FORMAT_VERSION, "provider": provider, "migrations": entries})
}

async fn postgres(schema: &str) -> Result<Vec<Entry>, &'static str> {
    let url = std::env::var("DATABASE_URL").map_err(|_| "DATABASE_URL is required")?;
    let options = PgConnectOptions::from_str(&url)
        .map_err(|_| "invalid PostgreSQL configuration")?
        .disable_statement_logging();
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(ACQUIRE_TIMEOUT)
        .connect_with(options)
        .await
        .map_err(|_| "PostgreSQL database unavailable")?;
    let mut tx = pool
        .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .await
        .map_err(|_| SHAPE_UNAVAILABLE)?;
    sqlx::query("SET LOCAL search_path = pg_catalog")
        .execute(&mut *tx)
        .await
        .map_err(|_| SHAPE_UNAVAILABLE)?;
    let found: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname=$1)")
            .bind(schema)
            .fetch_one(&mut *tx)
            .await
            .map_err(|_| SHAPE_UNAVAILABLE)?;
    if !found {
        return Err("PostgreSQL schema not found");
    }
    let entries = sqlx::query_as(include_str!("schema/postgres.sql"))
        .bind(schema)
        .fetch_all(&mut *tx)
        .await
        .map_err(|_| SHAPE_UNAVAILABLE)?;
    tx.commit().await.map_err(|_| SHAPE_UNAVAILABLE)?;
    Ok(entries)
}

async fn sqlite(file: &str) -> Result<Vec<Entry>, &'static str> {
    const INVALID_FILE: &str = "SQLite schema target must be an existing file";
    let file = std::fs::canonicalize(file).map_err(|_| INVALID_FILE)?;
    if !file.is_file() {
        return Err(INVALID_FILE);
    }
    let options = SqliteConnectOptions::new()
        .filename(&file)
        .create_if_missing(false)
        .read_only(true)
        .busy_timeout(ACQUIRE_TIMEOUT)
        .disable_statement_logging();
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .acquire_timeout(ACQUIRE_TIMEOUT)
        .connect_with(options)
        .await
        .map_err(|_| "SQLite database unavailable")?;
    sqlx::query_as(
        "SELECT tbl_name AS table_name, type AS kind, name, 0 AS ordinal, sql AS definition
         FROM main.sqlite_schema WHERE substr(tbl_name,1,7)='raddle_' LIMIT 4097",
    )
    .fetch_all(&pool)
    .await
    .map_err(|_| SHAPE_UNAVAILABLE)
}

async fn mariadb(database: &str) -> Result<Vec<Entry>, &'static str> {
    let url = std::env::var("RADDLE_MARIADB_DATABASE_URL")
        .map_err(|_| "RADDLE_MARIADB_DATABASE_URL is required")?;
    let options = MySqlConnectOptions::from_str(&url)
        .map_err(|_| "invalid MariaDB configuration")?
        .disable_statement_logging();
    if options.get_database() != Some(database) {
        return Err("MariaDB database does not match the configured URL");
    }
    let pool = MySqlPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(ACQUIRE_TIMEOUT)
        .connect_with(options)
        .await
        .map_err(|_| "MariaDB database unavailable")?;
    let mut tx = pool
        .begin_with("START TRANSACTION READ ONLY")
        .await
        .map_err(|_| SHAPE_UNAVAILABLE)?;
    let (actual, version): (String, String) = sqlx::query_as("SELECT DATABASE(), VERSION()")
        .fetch_one(&mut *tx)
        .await
        .map_err(|_| SHAPE_UNAVAILABLE)?;
    if actual != database || !version.contains("MariaDB") {
        return Err("configured connection is not the selected MariaDB database");
    }
    let entries = sqlx::query_as(include_str!("schema/mariadb.sql"))
        .fetch_all(&mut *tx)
        .await
        .map_err(|_| SHAPE_UNAVAILABLE)?;
    tx.commit().await.map_err(|_| SHAPE_UNAVAILABLE)?;
    Ok(entries)
}
