//! Wolverine V6.62.0 MariaDB/MySQL durability table inspection and dead-letter
//! helpers (`MDB-Q3`).
//!
//! Strictly operates on Wolverine's dedicated `storage_database`
//! (`wolverine_app`), never touches `raddle_app` or held F20 `#392`/`#393`, and
//! explicitly tags every snapshot `engine=mariadb-13.1.2`,
//! `oracle_mysql_credit=none`.

use std::sync::Arc;

use raddle_serialization::wolverine::{WolverineDecoded, WolverineEndpointBinding};
use sqlx::{MySqlPool, Row};
use uuid::Uuid;

use super::{
    WOLVERINE_MYSQL_ENGINE_TAG, WOLVERINE_MYSQL_LEADER_LOCK_NAME, WOLVERINE_MYSQL_ORACLE_CREDIT,
    WolverineMySqlError, quote_mysql_ident, wolverine_mysql_format_char36_uuid,
    wolverine_mysql_parse_char36_uuid, wolverine_mysql_validate_identifier,
};

/// Count and leader-lock snapshot across Wolverine's MariaDB durability database.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WolverineMySqlStorageSnapshot {
    /// Engine receipt tag (`mariadb-13.1.2`).
    pub engine: &'static str,
    /// Explicit zero Oracle MySQL credit tag (`none`).
    pub oracle_mysql_credit: &'static str,
    /// Inspected Wolverine durability database.
    pub storage_database: String,
    /// Rows in `wolverine_nodes` (`None` if table does not exist).
    pub wolverine_nodes: Option<i64>,
    /// Total rows in `wolverine_incoming_envelopes`.
    pub incoming_total: Option<i64>,
    /// Rows in `wolverine_incoming_envelopes` with `status = 'Handled'`.
    pub incoming_handled: Option<i64>,
    /// Rows in `wolverine_incoming_envelopes` with `owner_id <> 0`.
    pub incoming_owned: Option<i64>,
    /// Total rows in `wolverine_outgoing_envelopes`.
    pub outgoing_total: Option<i64>,
    /// Rows in `wolverine_outgoing_envelopes` with `owner_id <> 0`.
    pub outgoing_owned: Option<i64>,
    /// Total rows in `wolverine_dead_letters`.
    pub dead_letters: Option<i64>,
    /// Total rows in `wolverine_dead_letter_history`.
    pub dead_letter_history: Option<i64>,
    /// Total rows in `wolverine_control_queue`.
    pub control_queue: Option<i64>,
    /// Result of read-only `SELECT IS_FREE_LOCK('wolverine_9999999') = 1`.
    pub leader_lock_free: bool,
}

/// Decoded or non-poisoning placeholder binary body for `wolverine_dead_letters`.
#[derive(Clone, Debug)]
pub enum WolverineMySqlDeadLetterBody {
    /// Binary `LONGBLOB` decoded cleanly.
    Decoded(Box<WolverineDecoded>),
    /// Binary `LONGBLOB` was unreadable or unregistered; retained as placeholder.
    Placeholder,
}

/// Inspected row from `wolverine_dead_letters` (`CHAR(36)` `id`, `LONGBLOB` `body`).
#[derive(Clone, Debug)]
pub struct WolverineMySqlDeadLetterRow {
    /// Parsed non-nil UUID identity.
    pub id: Uuid,
    /// Raw `CHAR(36)` key stored in MariaDB.
    pub id_char36: String,
    /// Wire `message_type` column.
    pub message_type: String,
    /// Receiving endpoint URI (`received_at`).
    pub received_at: Option<String>,
    /// Exception type name.
    pub exception_type: Option<String>,
    /// Exception diagnostic message.
    pub exception_message: Option<String>,
    /// Failure group classifier.
    pub failure_group: Option<String>,
    /// Whether this dead letter is marked replayable.
    pub replayable: bool,
    /// Recorded replay count.
    pub replay_count: i64,
    /// Decoded binary payload or non-poisoning placeholder.
    pub body: WolverineMySqlDeadLetterBody,
}

/// Opt-in durability table inspector bound to Wolverine's MariaDB storage database.
#[derive(Clone)]
pub struct WolverineMySqlTables {
    storage_database: String,
    binding: Arc<WolverineEndpointBinding>,
}

impl WolverineMySqlTables {
    /// Binds to `storage_database`, refusing overlap with `raddle_database`.
    pub fn new(
        storage_database: impl Into<String>,
        raddle_database: &str,
        binding: Arc<WolverineEndpointBinding>,
    ) -> Result<Self, WolverineMySqlError> {
        let storage_database = storage_database.into();
        wolverine_mysql_validate_identifier(&storage_database)?;
        wolverine_mysql_validate_identifier(raddle_database)?;
        if storage_database.eq_ignore_ascii_case(raddle_database) {
            return Err(WolverineMySqlError::Invalid(
                "wolverine storage database must differ from raddle custody database",
            ));
        }
        Ok(Self {
            storage_database,
            binding,
        })
    }

    /// Returns the bound Wolverine durability database name.
    pub fn storage_database(&self) -> &str {
        &self.storage_database
    }

    /// Captures read-only counts and `IS_FREE_LOCK('wolverine_9999999')` status
    /// without acquiring any session lock.
    pub async fn inspect_storage_snapshot(
        &self,
        pool: &MySqlPool,
    ) -> Result<WolverineMySqlStorageSnapshot, WolverineMySqlError> {
        let db = &self.storage_database;
        let wolverine_nodes = count_if_exists(pool, db, "wolverine_nodes", None).await?;
        let incoming_total =
            count_if_exists(pool, db, "wolverine_incoming_envelopes", None).await?;
        let incoming_handled = count_if_exists(
            pool,
            db,
            "wolverine_incoming_envelopes",
            Some("status = 'Handled'"),
        )
        .await?;
        let incoming_owned = count_if_exists(
            pool,
            db,
            "wolverine_incoming_envelopes",
            Some("owner_id <> 0"),
        )
        .await?;
        let outgoing_total =
            count_if_exists(pool, db, "wolverine_outgoing_envelopes", None).await?;
        let outgoing_owned = count_if_exists(
            pool,
            db,
            "wolverine_outgoing_envelopes",
            Some("owner_id <> 0"),
        )
        .await?;
        let dead_letters = count_if_exists(pool, db, "wolverine_dead_letters", None).await?;
        let dead_letter_history =
            count_if_exists(pool, db, "wolverine_dead_letter_history", None).await?;
        let control_queue = count_if_exists(pool, db, "wolverine_control_queue", None).await?;
        let free_flag: Option<i64> = sqlx::query_scalar("SELECT IS_FREE_LOCK(?)")
            .bind(WOLVERINE_MYSQL_LEADER_LOCK_NAME)
            .fetch_one(pool)
            .await?;

        Ok(WolverineMySqlStorageSnapshot {
            engine: WOLVERINE_MYSQL_ENGINE_TAG,
            oracle_mysql_credit: WOLVERINE_MYSQL_ORACLE_CREDIT,
            storage_database: self.storage_database.clone(),
            wolverine_nodes,
            incoming_total,
            incoming_handled,
            incoming_owned,
            outgoing_total,
            outgoing_owned,
            dead_letters,
            dead_letter_history,
            control_queue,
            leader_lock_free: free_flag == Some(1),
        })
    }

    /// Reads up to `limit` rows from `wolverine_dead_letters` with `CHAR(36)`
    /// parsing and non-poisoning placeholder fallback for corrupt `LONGBLOB` bodies.
    pub async fn read_dead_letters(
        &self,
        pool: &MySqlPool,
        limit: u32,
    ) -> Result<Vec<WolverineMySqlDeadLetterRow>, WolverineMySqlError> {
        if !(1..=256).contains(&limit) {
            return Err(WolverineMySqlError::Invalid(
                "dead-letter limit must be within 1..=256",
            ));
        }
        let table = self.qualified("wolverine_dead_letters")?;
        let rows = sqlx::query(&format!(
            "SELECT id, body, message_type, received_at, exception_type, exception_message,
                    failure_group, replayable, CAST(COALESCE(replay_count, 0) AS SIGNED) AS replay_count
             FROM {table}
             ORDER BY sent_at, id
             LIMIT ?"
        ))
        .bind(i64::from(limit))
        .fetch_all(pool)
        .await?;

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let id_char36: String = row.try_get("id")?;
            let id = wolverine_mysql_parse_char36_uuid(&id_char36)?;
            let body_bytes: Vec<u8> = row.try_get("body")?;
            let body = match self.binding.decode_binary_single(&body_bytes) {
                Ok(decoded) => WolverineMySqlDeadLetterBody::Decoded(Box::new(decoded)),
                Err(_) => WolverineMySqlDeadLetterBody::Placeholder,
            };
            let replayable: bool = row.try_get("replayable")?;
            let replay_count: i64 = row.try_get("replay_count")?;
            out.push(WolverineMySqlDeadLetterRow {
                id,
                id_char36,
                message_type: row.try_get("message_type")?,
                received_at: row.try_get("received_at")?,
                exception_type: row.try_get("exception_type")?,
                exception_message: row.try_get("exception_message")?,
                failure_group: row.try_get("failure_group")?,
                replayable,
                replay_count,
                body,
            });
        }
        Ok(out)
    }

    /// Marks one `CHAR(36)` row in `wolverine_dead_letters` as `replayable = 1`.
    pub async fn mark_dead_letter_replayable(
        &self,
        pool: &MySqlPool,
        id: Uuid,
    ) -> Result<bool, WolverineMySqlError> {
        let table = self.qualified("wolverine_dead_letters")?;
        let id_char36 = wolverine_mysql_format_char36_uuid(id);
        let res = sqlx::query(&format!("UPDATE {table} SET replayable = 1 WHERE id = ?"))
            .bind(id_char36)
            .execute(pool)
            .await?;
        Ok(res.rows_affected() > 0)
    }

    fn qualified(&self, table: &str) -> Result<String, WolverineMySqlError> {
        Ok(format!(
            "{}.{}",
            quote_mysql_ident(&self.storage_database)?,
            quote_mysql_ident(table)?
        ))
    }
}

async fn count_if_exists(
    pool: &MySqlPool,
    db: &str,
    table: &str,
    where_clause: Option<&str>,
) -> Result<Option<i64>, WolverineMySqlError> {
    let exists: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM information_schema.tables
         WHERE table_schema = ? AND table_name = ?",
    )
    .bind(db)
    .bind(table)
    .fetch_one(pool)
    .await?;
    if exists == 0 {
        return Ok(None);
    }
    let qualified = format!("{}.{}", quote_mysql_ident(db)?, quote_mysql_ident(table)?);
    let sql = match where_clause {
        Some(clause) => format!("SELECT COUNT(*) FROM {qualified} WHERE {clause}"),
        None => format!("SELECT COUNT(*) FROM {qualified}"),
    };
    let count: i64 = sqlx::query_scalar(&sql).fetch_one(pool).await?;
    Ok(Some(count))
}
