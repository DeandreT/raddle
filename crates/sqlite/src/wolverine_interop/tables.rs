//! Wolverine V6.62.0 SQLite durability table inspection (`SQLITE-Q1..Q3`).
//!
//! Respects Wolverine's `{prefix}_wolverine_*` table prefixing, unprefixed bare
//! `wolverine_locks`, case-insensitive `lower(id)` UUID matching against
//! `Microsoft.Data.Sqlite` uppercase `Guid` bindings, and exact 5-column
//! `_scheduled` table layout verification.

use std::sync::Arc;

use raddle_serialization::wolverine::{WolverineDecoded, WolverineEndpointBinding};
use sqlx::{Row, SqlitePool};
use uuid::Uuid;

use super::{
    WOLVERINE_SQLITE_ENGINE_TAG, WOLVERINE_SQLITE_LOCKS_TABLE,
    WOLVERINE_SQLITE_ORACLE_MYSQL_CREDIT, WOLVERINE_SQLITE_SCHEDULED_COLUMNS, WolverineSqliteError,
    quote_sqlite_ident, wolverine_sqlite_format_uuid_queue, wolverine_sqlite_parse_uuid_ci,
    wolverine_sqlite_prefixed_table, wolverine_sqlite_scheduled_table_name,
    wolverine_sqlite_validate_identifier,
};

/// Read-only count, lock, and schema snapshot across Wolverine's SQLite tables.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WolverineSqliteStorageSnapshot {
    /// Engine receipt tag (`sqlite-wal`).
    pub engine: &'static str,
    /// Non-MySQL `oracle_mysql_credit` tag (`n/a`).
    pub oracle_mysql_credit: &'static str,
    /// Configured Wolverine durability prefix.
    pub storage_prefix: String,
    /// Rows in `{prefix}_wolverine_nodes` (`None` if table does not exist).
    pub wolverine_nodes: Option<i64>,
    /// Total rows in `{prefix}_wolverine_incoming_envelopes`.
    pub incoming_total: Option<i64>,
    /// Distinct lowercase IDs in `{prefix}_wolverine_incoming_envelopes` (`COUNT(DISTINCT lower(id))`).
    pub incoming_lowercase_distinct_ids: Option<i64>,
    /// Rows in `{prefix}_wolverine_incoming_envelopes` with `status = 'Handled'`.
    pub incoming_handled: Option<i64>,
    /// Rows in `{prefix}_wolverine_incoming_envelopes` with `owner_id <> 0`.
    pub incoming_owned: Option<i64>,
    /// Total rows in `{prefix}_wolverine_outgoing_envelopes`.
    pub outgoing_total: Option<i64>,
    /// Rows in `{prefix}_wolverine_outgoing_envelopes` with `owner_id <> 0`.
    pub outgoing_owned: Option<i64>,
    /// Total rows in `{prefix}_wolverine_dead_letters`.
    pub dead_letters: Option<i64>,
    /// Total rows in `{prefix}_wolverine_dead_letter_history`.
    pub dead_letter_history: Option<i64>,
    /// Rows in bare unprefixed `wolverine_locks` (`0` after clean Wolverine shutdown).
    pub active_locks: Option<i64>,
    /// Observed column names of `{transport_prefix}_wolverine_queue_<name>_scheduled` when checked.
    pub scheduled_columns: Option<Vec<String>>,
    /// Whether `scheduled_columns` matches [`WOLVERINE_SQLITE_SCHEDULED_COLUMNS`] (exact 5 cols, no `keep_until`).
    pub scheduled_layout_matches_v6_62: Option<bool>,
}

/// Decoded row from `{prefix}_wolverine_incoming_envelopes` found via
/// case-insensitive `lower(id)` lookup.
#[derive(Clone, Debug)]
pub struct WolverineSqliteIncomingRow {
    /// Parsed non-nil UUID identity.
    pub id: Uuid,
    /// Exact raw `id` text stored in SQLite (may be UPPERCASE from `Microsoft.Data.Sqlite`).
    pub raw_id: String,
    /// Wolverine status (`Incoming`, `Scheduled`, `Handled`).
    pub status: String,
    /// Owning Wolverine node number (`0` = unowned).
    pub owner_id: i64,
    /// Recorded delivery attempts.
    pub attempts: i64,
    /// Wire `message_type` column.
    pub message_type: String,
    /// Receiving endpoint URI (`received_at`).
    pub received_at: Option<String>,
    /// Decoded binary envelope (`None` when `status == "Handled"` and `body` is empty `BLOB`).
    pub decoded: Option<WolverineDecoded>,
}

/// Opt-in durability table inspector bound to Wolverine's SQLite table prefix.
#[derive(Clone)]
pub struct WolverineSqliteTables {
    storage_prefix: String,
    binding: Arc<WolverineEndpointBinding>,
}

impl WolverineSqliteTables {
    /// Binds to `storage_prefix`, refusing overlap with `raddle_prefix`.
    pub fn new(
        storage_prefix: impl Into<String>,
        raddle_prefix: &str,
        binding: Arc<WolverineEndpointBinding>,
    ) -> Result<Self, WolverineSqliteError> {
        let storage_prefix = storage_prefix.into();
        wolverine_sqlite_validate_identifier(&storage_prefix)?;
        wolverine_sqlite_validate_identifier(raddle_prefix)?;
        if storage_prefix.eq_ignore_ascii_case(raddle_prefix) {
            return Err(WolverineSqliteError::Invalid(
                "wolverine storage prefix must differ from raddle custody prefix",
            ));
        }
        Ok(Self {
            storage_prefix,
            binding,
        })
    }

    /// Returns the bound Wolverine durability prefix.
    pub fn storage_prefix(&self) -> &str {
        &self.storage_prefix
    }

    /// Captures read-only counts across `{prefix}_wolverine_*`, bare
    /// `wolverine_locks`, `COUNT(DISTINCT lower(id))` on incoming envelopes,
    /// and optionally verifies the exact 5-column `_scheduled` layout (`SQLITE-Q3`).
    pub async fn inspect_storage_snapshot(
        &self,
        pool: &SqlitePool,
        inspect_scheduled_queue: Option<(&str, &str)>,
    ) -> Result<WolverineSqliteStorageSnapshot, WolverineSqliteError> {
        let p = &self.storage_prefix;
        let nodes_t = wolverine_sqlite_prefixed_table(p, "wolverine_nodes")?;
        let inc_t = wolverine_sqlite_prefixed_table(p, "wolverine_incoming_envelopes")?;
        let out_t = wolverine_sqlite_prefixed_table(p, "wolverine_outgoing_envelopes")?;
        let dlq_t = wolverine_sqlite_prefixed_table(p, "wolverine_dead_letters")?;
        let dlq_hist_t = wolverine_sqlite_prefixed_table(p, "wolverine_dead_letter_history")?;

        let wolverine_nodes = count_if_exists(pool, &nodes_t, None).await?;
        let incoming_total = count_if_exists(pool, &inc_t, None).await?;
        let incoming_lowercase_distinct_ids = if table_exists(pool, &inc_t).await? {
            let inc_q = quote_sqlite_ident(&inc_t)?;
            let count: i64 =
                sqlx::query_scalar(&format!("SELECT COUNT(DISTINCT lower(id)) FROM {inc_q}"))
                    .fetch_one(pool)
                    .await?;
            Some(count)
        } else {
            None
        };
        let incoming_handled = count_if_exists(pool, &inc_t, Some("status = 'Handled'")).await?;
        let incoming_owned = count_if_exists(pool, &inc_t, Some("owner_id <> 0")).await?;
        let outgoing_total = count_if_exists(pool, &out_t, None).await?;
        let outgoing_owned = count_if_exists(pool, &out_t, Some("owner_id <> 0")).await?;
        let dead_letters = count_if_exists(pool, &dlq_t, None).await?;
        let dead_letter_history = count_if_exists(pool, &dlq_hist_t, None).await?;

        // Always bare unprefixed `wolverine_locks` per Wolverine.Sqlite V6.62.0.
        let active_locks = count_if_exists(pool, WOLVERINE_SQLITE_LOCKS_TABLE, None).await?;

        let (scheduled_columns, scheduled_layout_matches_v6_62) =
            if let Some((tr_prefix, queue_name)) = inspect_scheduled_queue {
                let sched_t = wolverine_sqlite_scheduled_table_name(tr_prefix, queue_name)?;
                if table_exists(pool, &sched_t).await? {
                    let cols = read_table_columns(pool, &sched_t).await?;
                    let exact = cols.len() == WOLVERINE_SQLITE_SCHEDULED_COLUMNS.len()
                        && cols
                            .iter()
                            .zip(WOLVERINE_SQLITE_SCHEDULED_COLUMNS.iter())
                            .all(|(actual, expected)| actual == expected);
                    (Some(cols), Some(exact))
                } else {
                    (None, None)
                }
            } else {
                (None, None)
            };

        Ok(WolverineSqliteStorageSnapshot {
            engine: WOLVERINE_SQLITE_ENGINE_TAG,
            oracle_mysql_credit: WOLVERINE_SQLITE_ORACLE_MYSQL_CREDIT,
            storage_prefix: self.storage_prefix.clone(),
            wolverine_nodes,
            incoming_total,
            incoming_lowercase_distinct_ids,
            incoming_handled,
            incoming_owned,
            outgoing_total,
            outgoing_owned,
            dead_letters,
            dead_letter_history,
            active_locks,
            scheduled_columns,
            scheduled_layout_matches_v6_62,
        })
    }

    /// Finds one incoming envelope by case-insensitive `lower(id)` match
    /// (accommodating `Microsoft.Data.Sqlite` uppercase `Guid` storage, `SQLITE-Q1`).
    pub async fn find_incoming_by_id_ci(
        &self,
        pool: &SqlitePool,
        id: Uuid,
    ) -> Result<Option<WolverineSqliteIncomingRow>, WolverineSqliteError> {
        let inc_t =
            wolverine_sqlite_prefixed_table(&self.storage_prefix, "wolverine_incoming_envelopes")?;
        let inc_q = quote_sqlite_ident(&inc_t)?;
        let lower_id = wolverine_sqlite_format_uuid_queue(id);
        let row = sqlx::query(&format!(
            "SELECT id, status, owner_id, attempts, body, message_type, received_at
             FROM {inc_q}
             WHERE lower(id) = ?
             LIMIT 1"
        ))
        .bind(lower_id)
        .fetch_optional(pool)
        .await?;

        let Some(row) = row else {
            return Ok(None);
        };
        let raw_id: String = row.try_get("id")?;
        let parsed_id = wolverine_sqlite_parse_uuid_ci(&raw_id)?;
        let status: String = row.try_get("status")?;
        let body: Vec<u8> = row.try_get("body")?;
        let decoded = if body.is_empty() && status == "Handled" {
            None
        } else {
            Some(self.binding.decode_binary_single(&body)?)
        };

        Ok(Some(WolverineSqliteIncomingRow {
            id: parsed_id,
            raw_id,
            status,
            owner_id: row.try_get("owner_id")?,
            attempts: row.try_get("attempts")?,
            message_type: row.try_get("message_type")?,
            received_at: row.try_get("received_at")?,
            decoded,
        }))
    }
}

async fn table_exists(pool: &SqlitePool, table: &str) -> Result<bool, WolverineSqliteError> {
    let count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?")
            .bind(table)
            .fetch_one(pool)
            .await?;
    Ok(count > 0)
}

async fn count_if_exists(
    pool: &SqlitePool,
    table: &str,
    where_clause: Option<&str>,
) -> Result<Option<i64>, WolverineSqliteError> {
    if !table_exists(pool, table).await? {
        return Ok(None);
    }
    let table_q = quote_sqlite_ident(table)?;
    let sql = match where_clause {
        Some(clause) => format!("SELECT COUNT(*) FROM {table_q} WHERE {clause}"),
        None => format!("SELECT COUNT(*) FROM {table_q}"),
    };
    let count: i64 = sqlx::query_scalar(&sql).fetch_one(pool).await?;
    Ok(Some(count))
}

async fn read_table_columns(
    pool: &SqlitePool,
    table: &str,
) -> Result<Vec<String>, WolverineSqliteError> {
    let table_q = quote_sqlite_ident(table)?;
    let rows = sqlx::query(&format!("PRAGMA table_info({table_q})"))
        .fetch_all(pool)
        .await?;
    let mut cols = Vec::with_capacity(rows.len());
    for row in rows {
        cols.push(row.try_get::<String, _>("name")?);
    }
    Ok(cols)
}
