//! Wolverine V6.62.0 PostgreSQL durability table readers, dead-letter replay
//! helpers, and `wolverine_control_queue` interop adapter (`PG-Q4`).
//!
//! Strictly operates on Wolverine's dedicated `storage_schema` (never touching
//! Raddle's `raddle_*` tables or held `#396` partitioned inbox code).

use std::sync::Arc;

use chrono::{DateTime, Utc};
use raddle::wire::Envelope;
use raddle_serialization::wolverine::{
    WolverineDecoded, WolverineEndpointBinding, WolverineMetadata,
};
use sqlx::{PgPool, Row};
use uuid::Uuid;

use super::{
    WOLVERINE_PG_ENGINE_TAG, WOLVERINE_PG_ORACLE_MYSQL_CREDIT, WolverinePgError, quote_pg_ident,
    wolverine_pg_control_uri, wolverine_pg_validate_identifier,
};

/// Count and advisory-lock snapshot across Wolverine's PostgreSQL durability tables.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WolverinePgStorageSnapshot {
    /// Engine receipt tag (`postgresql-18.7`).
    pub engine: &'static str,
    /// Non-MySQL `oracle_mysql_credit` tag (`n/a`).
    pub oracle_mysql_credit: &'static str,
    /// Inspected Wolverine durability schema.
    pub storage_schema: String,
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
    /// Advisory locks held by other PostgreSQL backends (`pg_locks`).
    pub active_advisory_locks: i64,
}

/// Decoded row from `wolverine_incoming_envelopes`.
#[derive(Clone, Debug)]
pub struct WolverinePgIncomingRow {
    /// Envelope identity (`id uuid`).
    pub id: Uuid,
    /// Wolverine status (`Incoming`, `Scheduled`, `Handled`).
    pub status: String,
    /// Wolverine owner node number (`0` = `TransportConstants.AnyNode`).
    pub owner_id: i32,
    /// Optional scheduled execution time.
    pub execution_time: Option<DateTime<Utc>>,
    /// Recorded delivery attempts.
    pub attempts: i32,
    /// Wire `message_type` column.
    pub message_type: String,
    /// Receiving endpoint URI (`received_at`).
    pub received_at: Option<String>,
    /// Optional retention cutoff (`keep_until`).
    pub keep_until: Option<DateTime<Utc>>,
    /// Decoded binary envelope (`None` when `status == "Handled"` and `body` is empty `bytea`).
    pub decoded: Option<WolverineDecoded>,
}

/// Decoded row from `wolverine_outgoing_envelopes`.
#[derive(Clone, Debug)]
pub struct WolverinePgOutgoingRow {
    /// Envelope identity (`id uuid`).
    pub id: Uuid,
    /// Owning Wolverine node number (`0` = unowned).
    pub owner_id: i32,
    /// Outgoing destination URI.
    pub destination: String,
    /// Optional expiration cutoff (`deliver_by`).
    pub deliver_by: Option<DateTime<Utc>>,
    /// Recorded send attempts.
    pub attempts: i32,
    /// Wire `message_type` column.
    pub message_type: String,
    /// Decoded binary envelope body.
    pub decoded: WolverineDecoded,
}

/// Decoded or placeholder dead-letter binary payload matching Wolverine's
/// `DatabasePersistence.ReadDeadLetterBodyAsync` non-poisoning rule.
#[derive(Clone, Debug)]
pub enum WolverinePgDeadLetterBody {
    /// Binary `EnvelopeSerializer` payload decoded cleanly.
    Decoded(Box<WolverineDecoded>),
    /// Binary payload was unreadable or unregistered; retained as a placeholder
    /// so healthy sibling dead-letter rows still read cleanly (`PG-Q4`).
    Placeholder,
}

/// Inspected row from `wolverine_dead_letters`.
#[derive(Clone, Debug)]
pub struct WolverinePgDeadLetterRow {
    /// Dead-letter identity (`id uuid`).
    pub id: Uuid,
    /// Wire `message_type` column.
    pub message_type: String,
    /// Receiving endpoint URI (`received_at`).
    pub received_at: Option<String>,
    /// Exception CLR/application type name.
    pub exception_type: Option<String>,
    /// Exception diagnostic message.
    pub exception_message: Option<String>,
    /// Failure group classifier.
    pub failure_group: Option<String>,
    /// Whether this row is marked replayable.
    pub replayable: bool,
    /// Recorded replay count (`replay_count`).
    pub replay_count: i32,
    /// Decoded binary body or non-poisoning placeholder.
    pub body: WolverinePgDeadLetterBody,
}

/// One valid decoded control-queue row from `wolverine_control_queue`.
#[derive(Clone, Debug)]
pub struct WolverinePgControlRow {
    /// Control message identity (`id uuid`).
    pub id: Uuid,
    /// Target Wolverine node identity (`node_id uuid`).
    pub node_id: Uuid,
    /// Wire `message_type` column.
    pub message_type: String,
    /// Optional control expiry timestamp (`expires`).
    pub expires: Option<DateTime<Utc>>,
    /// Decoded binary envelope disposition.
    pub decoded: WolverineDecoded,
}

/// Summary returned after polling `wolverine_control_queue` for one node.
#[derive(Clone, Debug)]
pub struct WolverinePgControlPollReport {
    /// Valid decoded control rows drained from the queue.
    pub accepted: Vec<WolverinePgControlRow>,
    /// Oversized or corrupt control rows discarded so valid messages continue draining.
    pub discarded_corrupt_or_oversized: usize,
}

/// Opt-in reader and control-queue helper bound to Wolverine's dedicated
/// PostgreSQL durability schema (`wolverine_app`).
#[derive(Clone)]
pub struct WolverinePgTables {
    storage_schema: String,
    binding: Arc<WolverineEndpointBinding>,
}

impl WolverinePgTables {
    /// Binds to Wolverine's `storage_schema`, refusing overlap with `raddle_schema`.
    pub fn new(
        storage_schema: impl Into<String>,
        raddle_schema: &str,
        binding: Arc<WolverineEndpointBinding>,
    ) -> Result<Self, WolverinePgError> {
        let storage_schema = storage_schema.into();
        wolverine_pg_validate_identifier(&storage_schema)?;
        wolverine_pg_validate_identifier(raddle_schema)?;
        if storage_schema.eq_ignore_ascii_case(raddle_schema) {
            return Err(WolverinePgError::Invalid(
                "wolverine storage schema must differ from raddle custody schema",
            ));
        }
        Ok(Self {
            storage_schema,
            binding,
        })
    }

    /// Returns the bound Wolverine durability schema name.
    pub fn storage_schema(&self) -> &str {
        &self.storage_schema
    }

    /// Captures read-only table counts and non-self advisory locks for `PG-Q4`
    /// and post-shutdown teardown proofs.
    pub async fn inspect_storage_snapshot(
        &self,
        pool: &PgPool,
    ) -> Result<WolverinePgStorageSnapshot, WolverinePgError> {
        let s = &self.storage_schema;
        let wolverine_nodes = count_if_exists(pool, s, "wolverine_nodes", None).await?;
        let incoming_total = count_if_exists(pool, s, "wolverine_incoming_envelopes", None).await?;
        let incoming_handled = count_if_exists(
            pool,
            s,
            "wolverine_incoming_envelopes",
            Some("status = 'Handled'"),
        )
        .await?;
        let incoming_owned = count_if_exists(
            pool,
            s,
            "wolverine_incoming_envelopes",
            Some("owner_id <> 0"),
        )
        .await?;
        let outgoing_total = count_if_exists(pool, s, "wolverine_outgoing_envelopes", None).await?;
        let outgoing_owned = count_if_exists(
            pool,
            s,
            "wolverine_outgoing_envelopes",
            Some("owner_id <> 0"),
        )
        .await?;
        let dead_letters = count_if_exists(pool, s, "wolverine_dead_letters", None).await?;
        let dead_letter_history =
            count_if_exists(pool, s, "wolverine_dead_letter_history", None).await?;
        let control_queue = count_if_exists(pool, s, "wolverine_control_queue", None).await?;
        let active_advisory_locks: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM pg_locks WHERE locktype = 'advisory' AND pid <> pg_backend_pid()",
        )
        .fetch_one(pool)
        .await?;

        Ok(WolverinePgStorageSnapshot {
            engine: WOLVERINE_PG_ENGINE_TAG,
            oracle_mysql_credit: WOLVERINE_PG_ORACLE_MYSQL_CREDIT,
            storage_schema: self.storage_schema.clone(),
            wolverine_nodes,
            incoming_total,
            incoming_handled,
            incoming_owned,
            outgoing_total,
            outgoing_owned,
            dead_letters,
            dead_letter_history,
            control_queue,
            active_advisory_locks,
        })
    }

    /// Reads one row from `wolverine_incoming_envelopes` by `id`.
    ///
    /// Permits empty `body` (`[]`) when `status == "Handled"`, matching Wolverine
    /// V6.62.0's already-handled inbox insertion contract.
    pub async fn read_incoming_envelope(
        &self,
        pool: &PgPool,
        id: Uuid,
    ) -> Result<Option<WolverinePgIncomingRow>, WolverinePgError> {
        let table = self.qualified("wolverine_incoming_envelopes")?;
        let row = sqlx::query(&format!(
            "SELECT id, status, owner_id, execution_time, attempts, body, message_type, received_at, keep_until
             FROM {table}
             WHERE id = $1
             LIMIT 1"
        ))
        .bind(id)
        .fetch_optional(pool)
        .await?;

        let Some(row) = row else {
            return Ok(None);
        };
        let status: String = row.try_get("status")?;
        let body: Vec<u8> = row.try_get("body")?;
        let decoded = if body.is_empty() && status == "Handled" {
            None
        } else {
            Some(self.binding.decode_binary_single(&body)?)
        };

        Ok(Some(WolverinePgIncomingRow {
            id: row.try_get("id")?,
            status,
            owner_id: row.try_get("owner_id")?,
            execution_time: row.try_get("execution_time")?,
            attempts: row.try_get("attempts")?,
            message_type: row.try_get("message_type")?,
            received_at: row.try_get("received_at")?,
            keep_until: row.try_get("keep_until")?,
            decoded,
        }))
    }

    /// Reads one row from `wolverine_outgoing_envelopes` by `id`.
    pub async fn read_outgoing_envelope(
        &self,
        pool: &PgPool,
        id: Uuid,
    ) -> Result<Option<WolverinePgOutgoingRow>, WolverinePgError> {
        let table = self.qualified("wolverine_outgoing_envelopes")?;
        let row = sqlx::query(&format!(
            "SELECT id, owner_id, destination, deliver_by, body, attempts, message_type
             FROM {table}
             WHERE id = $1"
        ))
        .bind(id)
        .fetch_optional(pool)
        .await?;

        let Some(row) = row else {
            return Ok(None);
        };
        let body: Vec<u8> = row.try_get("body")?;
        let decoded = self.binding.decode_binary_single(&body)?;

        Ok(Some(WolverinePgOutgoingRow {
            id: row.try_get("id")?,
            owner_id: row.try_get("owner_id")?,
            destination: row.try_get("destination")?,
            deliver_by: row.try_get("deliver_by")?,
            attempts: row.try_get("attempts")?,
            message_type: row.try_get("message_type")?,
            decoded,
        }))
    }

    /// Reads up to `limit` rows from `wolverine_dead_letters`. Unreadable binary
    /// `body` payloads become [`WolverinePgDeadLetterBody::Placeholder`] rather
    /// than failing reads of healthy siblings (`PG-Q4`).
    pub async fn read_dead_letters(
        &self,
        pool: &PgPool,
        limit: u32,
    ) -> Result<Vec<WolverinePgDeadLetterRow>, WolverinePgError> {
        if !(1..=256).contains(&limit) {
            return Err(WolverinePgError::Invalid(
                "dead-letter limit must be within 1..=256",
            ));
        }
        let table = self.qualified("wolverine_dead_letters")?;
        let rows = sqlx::query(&format!(
            "SELECT id, body, message_type, received_at, exception_type, exception_message,
                    failure_group, replayable, COALESCE(replay_count, 0) AS replay_count
             FROM {table}
             ORDER BY sent_at NULLS LAST, id
             LIMIT $1"
        ))
        .bind(i64::from(limit))
        .fetch_all(pool)
        .await?;

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let body_bytes: Vec<u8> = row.try_get("body")?;
            let body = match self.binding.decode_binary_single(&body_bytes) {
                Ok(decoded) => WolverinePgDeadLetterBody::Decoded(Box::new(decoded)),
                Err(_) => WolverinePgDeadLetterBody::Placeholder,
            };
            out.push(WolverinePgDeadLetterRow {
                id: row.try_get("id")?,
                message_type: row.try_get("message_type")?,
                received_at: row.try_get("received_at")?,
                exception_type: row.try_get("exception_type")?,
                exception_message: row.try_get("exception_message")?,
                failure_group: row.try_get("failure_group")?,
                replayable: row.try_get("replayable")?,
                replay_count: row.try_get("replay_count")?,
                body,
            });
        }
        Ok(out)
    }

    /// Marks one row in `wolverine_dead_letters` as `replayable = true`.
    pub async fn mark_dead_letter_replayable(
        &self,
        pool: &PgPool,
        id: Uuid,
    ) -> Result<bool, WolverinePgError> {
        let table = self.qualified("wolverine_dead_letters")?;
        let res = sqlx::query(&format!(
            "UPDATE {table} SET replayable = true WHERE id = $1"
        ))
        .bind(id)
        .execute(pool)
        .await?;
        Ok(res.rows_affected() > 0)
    }

    /// Enqueues one binary `EnvelopeSerializer` control message into
    /// `wolverine_control_queue` addressed to `dbcontrol://<node_id>`.
    pub async fn enqueue_control_envelope(
        &self,
        pool: &PgPool,
        node_id: Uuid,
        envelope: &Envelope,
        metadata: &WolverineMetadata,
        expires: Option<DateTime<Utc>>,
    ) -> Result<Uuid, WolverinePgError> {
        if node_id.is_nil() {
            return Err(WolverinePgError::Invalid("control node_id cannot be nil"));
        }
        let mut out_meta = metadata.clone();
        if out_meta.destination.is_none() {
            out_meta.destination = Some(wolverine_pg_control_uri(node_id).to_string());
        }
        let wire_type = self
            .binding
            .aliases()
            .resolve_outgoing(envelope.contract(), envelope.version())?
            .to_owned();
        let body = self
            .binding
            .encode_binary_single(envelope, &out_meta, None)?;

        let table = self.qualified("wolverine_control_queue")?;
        sqlx::query(&format!(
            "INSERT INTO {table} (id, message_type, node_id, body, posted, expires)
             VALUES ($1, $2, $3, $4, now(), $5)
             ON CONFLICT (id) DO NOTHING"
        ))
        .bind(envelope.id())
        .bind(&wire_type)
        .bind(node_id)
        .bind(body)
        .bind(expires)
        .execute(pool)
        .await?;
        Ok(envelope.id())
    }

    /// Explicit negative-control injector writing oversized or corrupt bytes
    /// into `wolverine_control_queue` (`PG-Q4`).
    pub async fn enqueue_raw_control_for_negative_control(
        &self,
        pool: &PgPool,
        id: Uuid,
        node_id: Uuid,
        message_type: &str,
        body: &[u8],
        expires: Option<DateTime<Utc>>,
    ) -> Result<bool, WolverinePgError> {
        if id.is_nil() || node_id.is_nil() || message_type.is_empty() || message_type.len() > 512 {
            return Err(WolverinePgError::Invalid(
                "invalid negative-control control_queue parameters",
            ));
        }
        let table = self.qualified("wolverine_control_queue")?;
        let res = sqlx::query(&format!(
            "INSERT INTO {table} (id, message_type, node_id, body, posted, expires)
             VALUES ($1, $2, $3, $4, now(), $5)
             ON CONFLICT (id) DO NOTHING"
        ))
        .bind(id)
        .bind(message_type)
        .bind(node_id)
        .bind(body)
        .bind(expires)
        .execute(pool)
        .await?;
        Ok(res.rows_affected() > 0)
    }

    /// Polls `wolverine_control_queue` for `node_id`, enforcing `max_body_bytes`
    /// (`MaxIncomingEnvelopeDataSize`, defaulting via
    /// [`super::WOLVERINE_PG_DEFAULT_MAX_CONTROL_BYTES`]) and discarding oversized or
    /// corrupt rows so healthy control messages keep draining (`PG-Q4`).
    pub async fn poll_control_queue(
        &self,
        pool: &PgPool,
        node_id: Uuid,
        max_body_bytes: usize,
        limit: u32,
    ) -> Result<WolverinePgControlPollReport, WolverinePgError> {
        if node_id.is_nil()
            || max_body_bytes == 0
            || max_body_bytes > 16 * 1024 * 1024
            || !(1..=256).contains(&limit)
        {
            return Err(WolverinePgError::Invalid(
                "invalid control_queue poll bounds",
            ));
        }
        type RawControlRow = (Uuid, String, Vec<u8>, Option<DateTime<Utc>>);
        let table = self.qualified("wolverine_control_queue")?;
        let mut tx = pool.begin().await?;
        let rows: Vec<RawControlRow> = sqlx::query_as(&format!(
            "SELECT id, message_type, body, expires
             FROM {table}
             WHERE node_id = $1
             ORDER BY posted, id
             LIMIT $2
             FOR UPDATE SKIP LOCKED"
        ))
        .bind(node_id)
        .bind(i64::from(limit))
        .fetch_all(&mut *tx)
        .await?;

        let mut report = WolverinePgControlPollReport {
            accepted: Vec::new(),
            discarded_corrupt_or_oversized: 0,
        };

        for (id, message_type, body, expires) in rows {
            sqlx::query(&format!("DELETE FROM {table} WHERE id = $1"))
                .bind(id)
                .execute(&mut *tx)
                .await?;
            if body.len() > max_body_bytes {
                report.discarded_corrupt_or_oversized += 1;
                continue;
            }
            match self.binding.decode_binary_single(&body) {
                Ok(decoded) => report.accepted.push(WolverinePgControlRow {
                    id,
                    node_id,
                    message_type,
                    expires,
                    decoded,
                }),
                Err(_) => {
                    report.discarded_corrupt_or_oversized += 1;
                }
            }
        }
        tx.commit().await?;
        Ok(report)
    }

    fn qualified(&self, table: &str) -> Result<String, WolverinePgError> {
        Ok(format!(
            "{}.{}",
            quote_pg_ident(&self.storage_schema)?,
            quote_pg_ident(table)?
        ))
    }
}

async fn count_if_exists(
    pool: &PgPool,
    schema: &str,
    table: &str,
    where_clause: Option<&str>,
) -> Result<Option<i64>, WolverinePgError> {
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS (
            SELECT 1 FROM information_schema.tables
            WHERE table_schema = $1 AND table_name = $2
        )",
    )
    .bind(schema)
    .bind(table)
    .fetch_one(pool)
    .await?;
    if !exists {
        return Ok(None);
    }
    let qualified = format!("{}.{}", quote_pg_ident(schema)?, quote_pg_ident(table)?);
    let sql = match where_clause {
        Some(clause) => format!("SELECT COUNT(*) FROM {qualified} WHERE {clause}"),
        None => format!("SELECT COUNT(*) FROM {qualified}"),
    };
    let count: i64 = sqlx::query_scalar(&sql).fetch_one(pool).await?;
    Ok(Some(count))
}
