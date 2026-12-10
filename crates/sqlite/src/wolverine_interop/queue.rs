//! Bidirectional file-based SQLite WAL SQL-transport queue adapter (`SQLITE-Q1..Q3`).
//!
//! Uses `BEGIN IMMEDIATE` write transactions, lowercase hyphenated UUID text,
//! `yyyy-MM-dd HH:mm:ss.fffffff` UTC text timestamps with `julianday()`
//! comparisons, `EnvelopeSerializer` binary `BLOB` bodies, exact 5-column
//! `_scheduled` layout (without `keep_until`), and implicit `rowid` tie order.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use raddle::wire::Envelope;
use raddle_serialization::wolverine::{
    WolverineDecoded, WolverineEndpointBinding, WolverineError, WolverineMetadata,
};
use sqlx::{SqliteConnection, SqlitePool};
use uuid::Uuid;

use crate::{Delivery, DeliveryKind, Store};

use super::{
    WOLVERINE_SQLITE_ENGINE_TAG, WOLVERINE_SQLITE_ORACLE_MYSQL_CREDIT, WolverineSqliteConfig,
    WolverineSqliteError, quote_sqlite_ident, wolverine_sqlite_format_utc,
    wolverine_sqlite_format_uuid_queue, wolverine_sqlite_parse_utc, wolverine_sqlite_parse_uuid_ci,
    wolverine_sqlite_queue_table_name, wolverine_sqlite_queue_uri,
    wolverine_sqlite_scheduled_table_name,
};

/// Handling policy when a dequeued SQLite queue row fails UUID parsing, binary
/// decoding, alias lookup, or identity validation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WolverineSqliteMalformedPolicy {
    /// Delete the unreadable/unregistered row and record a payload-free
    /// rejection so healthy sibling rows continue draining.
    DiscardAndRecord,
    /// Abort and roll back the `BEGIN IMMEDIATE` transaction so the row stays
    /// in the queue table for rollback-recovery verification (`SQLITE-Q2`).
    RollbackBatch,
}

/// Confirmed enqueue receipt for one ready or scheduled SQLite transport row.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WolverineSqliteEnqueueReceipt {
    /// Engine receipt tag (`sqlite-wal`).
    pub engine: &'static str,
    /// Non-MySQL `oracle_mysql_credit` tag (`n/a`).
    pub oracle_mysql_credit: &'static str,
    /// Enqueued envelope identity.
    pub id: Uuid,
    /// Exact lowercase hyphenated `TEXT` key written into the queue table.
    pub id_text: String,
    /// Wolverine wire `message_type` column value.
    pub message_type: String,
    /// Unquoted target table name.
    pub table: String,
    /// Whether a new row was inserted (`false` on duplicate `INSERT OR IGNORE`).
    pub inserted: bool,
}

/// One decoded application message accepted from `{prefix}_wolverine_queue_<name>`
/// and staged atomically into Raddle SQLite custody (`SQLITE-Q2`).
#[derive(Clone, Debug)]
pub struct WolverineSqliteAcceptedMessage {
    /// Parsed non-nil UUID identity.
    pub row_id: Uuid,
    /// Raw `id` text observed on the transport row.
    pub raw_id: String,
    /// Canonical validated Raddle envelope staged into `raddle_jobs`.
    pub envelope: Envelope,
    /// Retained untrusted Wolverine wire metadata sidecar.
    pub metadata: WolverineMetadata,
    /// Job identities committed in `raddle_jobs` for this message.
    pub staged_job_ids: Vec<Uuid>,
}

/// Payload-free record of a malformed or unregistered SQLite transport row.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WolverineSqliteRejectedRow {
    /// Raw `id` text observed on the transport row.
    pub raw_id: String,
    /// Untrusted `message_type` column observed on the row.
    pub message_type: String,
    /// Short payload-free refusal reason.
    pub reason: &'static str,
}

/// Bounded summary returned by one SQLite transport poll sweep (`SQLITE-Q2`).
#[derive(Clone, Debug)]
pub struct WolverineSqlitePollReport {
    /// Engine receipt tag (`sqlite-wal`).
    pub engine: &'static str,
    /// Non-MySQL `oracle_mysql_credit` tag (`n/a`).
    pub oracle_mysql_credit: &'static str,
    /// Total rows examined during this sweep.
    pub scanned: usize,
    /// Application messages decoded and atomically staged into Raddle custody.
    pub accepted: Vec<WolverineSqliteAcceptedMessage>,
    /// Rows swept without business effect because `julianday(keep_until) < julianday(now)`.
    pub expired_discarded: usize,
    /// Transport-level control/ack/failure-ack frames settled without app staging.
    pub controls_handled: usize,
    /// Malformed or unregistered rows rejected without stalling healthy siblings.
    pub rejected: Vec<WolverineSqliteRejectedRow>,
}

/// Opt-in bidirectional adapter for one Wolverine V6.62.0 file-based SQLite WAL
/// transport queue (`{prefix}_wolverine_queue_<name>` + 5-column `_scheduled`).
#[derive(Clone)]
pub struct WolverineSqliteQueue {
    config: WolverineSqliteConfig,
    binding: Arc<WolverineEndpointBinding>,
    ready_table: String,
    scheduled_table: String,
}

impl WolverineSqliteQueue {
    /// Validates configuration and binds an explicit alias/codec endpoint.
    pub fn new(
        config: WolverineSqliteConfig,
        binding: Arc<WolverineEndpointBinding>,
    ) -> Result<Self, WolverineSqliteError> {
        config.validate()?;
        let ready_table =
            wolverine_sqlite_queue_table_name(&config.transport_prefix, &config.queue_name)?;
        let scheduled_table =
            wolverine_sqlite_scheduled_table_name(&config.transport_prefix, &config.queue_name)?;
        Ok(Self {
            config,
            binding,
            ready_table,
            scheduled_table,
        })
    }

    /// Borrows the validated queue configuration.
    pub fn config(&self) -> &WolverineSqliteConfig {
        &self.config
    }

    /// Borrows the shared Wolverine wire binding.
    pub fn binding(&self) -> &WolverineEndpointBinding {
        &self.binding
    }

    /// Returns the unquoted ready queue table name (`{prefix}_wolverine_queue_<name>`).
    pub fn ready_table(&self) -> &str {
        &self.ready_table
    }

    /// Returns the unquoted 5-column scheduled queue table name.
    pub fn scheduled_table(&self) -> &str {
        &self.scheduled_table
    }

    /// Explicitly provisions ONLY Wolverine's SQLite transport tables inside a
    /// `BEGIN IMMEDIATE` transaction, matching Wolverine V6.62.0's exact
    /// 5-column `ScheduledMessageTable` (no `keep_until`) and never touching
    /// `raddle_*` tables or SQLx migrations.
    pub async fn provision_transport_tables(
        &self,
        pool: &SqlitePool,
    ) -> Result<(), WolverineSqliteError> {
        let ready_q = quote_sqlite_ident(&self.ready_table)?;
        let scheduled_q = quote_sqlite_ident(&self.scheduled_table)?;
        let mut tx = pool.begin_with("BEGIN IMMEDIATE").await?;
        sqlx::query(&format!(
            "CREATE TABLE IF NOT EXISTS {ready_q} (
                id TEXT PRIMARY KEY,
                body BLOB NOT NULL,
                message_type TEXT NOT NULL,
                keep_until TEXT NULL,
                timestamp TEXT DEFAULT (datetime('now'))
            )"
        ))
        .execute(&mut *tx)
        .await?;
        sqlx::query(&format!(
            "CREATE TABLE IF NOT EXISTS {scheduled_q} (
                id TEXT PRIMARY KEY,
                body BLOB NOT NULL,
                message_type TEXT NOT NULL,
                execution_time TEXT NOT NULL,
                timestamp TEXT DEFAULT (datetime('now'))
            )"
        ))
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Encodes `envelope` in Wolverine V6.62.0 `EnvelopeSerializer` binary format
    /// (`BLOB`) with lowercase hyphenated `id` and `yyyy-MM-dd HH:mm:ss.fffffff`
    /// UTC timestamps, inserting inside `BEGIN IMMEDIATE` (`SQLITE-Q1` `R→W`).
    pub async fn send(
        &self,
        pool: &SqlitePool,
        envelope: &Envelope,
        metadata: &WolverineMetadata,
        now: DateTime<Utc>,
        media_override: Option<&str>,
    ) -> Result<WolverineSqliteEnqueueReceipt, WolverineSqliteError> {
        let mut out_meta = metadata.clone();
        if out_meta.destination.is_none() {
            out_meta.destination =
                Some(wolverine_sqlite_queue_uri(&self.config.queue_name, None)?.to_string());
        }
        let keep_until = out_meta.keep_until.or(out_meta.deliver_by);
        out_meta.keep_until = keep_until;

        let wire_type = self
            .binding
            .aliases()
            .resolve_outgoing(envelope.contract(), envelope.version())?
            .to_owned();
        let body = self
            .binding
            .encode_binary_single(envelope, &out_meta, media_override)?;
        let id_text = wolverine_sqlite_format_uuid_queue(envelope.id());
        let keep_until_text = keep_until.map(wolverine_sqlite_format_utc);
        let ts_text = wolverine_sqlite_format_utc(now);

        let ready_q = quote_sqlite_ident(&self.ready_table)?;
        let mut tx = pool.begin_with("BEGIN IMMEDIATE").await?;
        let res = sqlx::query(&format!(
            "INSERT OR IGNORE INTO {ready_q} (id, body, message_type, keep_until, timestamp)
             VALUES (?, ?, ?, ?, ?)"
        ))
        .bind(&id_text)
        .bind(body)
        .bind(&wire_type)
        .bind(keep_until_text)
        .bind(ts_text)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;

        Ok(WolverineSqliteEnqueueReceipt {
            engine: WOLVERINE_SQLITE_ENGINE_TAG,
            oracle_mysql_credit: WOLVERINE_SQLITE_ORACLE_MYSQL_CREDIT,
            id: envelope.id(),
            id_text,
            message_type: wire_type,
            table: self.ready_table.clone(),
            inserted: res.rows_affected() > 0,
        })
    }

    /// Explicit negative-control injector writing raw `BLOB` / unregistered
    /// alias / expired `keep_until` into the ready queue without relaxing
    /// [`Self::send`] (`SQLITE-Q1`).
    pub async fn send_raw_for_negative_control(
        &self,
        pool: &SqlitePool,
        raw_id: &str,
        message_type: &str,
        body: &[u8],
        keep_until: Option<DateTime<Utc>>,
        now: DateTime<Utc>,
    ) -> Result<bool, WolverineSqliteError> {
        if raw_id.is_empty()
            || raw_id.len() > 64
            || message_type.is_empty()
            || message_type.len() > 512
        {
            return Err(WolverineSqliteError::Invalid(
                "negative control requires bounded raw_id and message_type",
            ));
        }
        let ready_q = quote_sqlite_ident(&self.ready_table)?;
        let keep_until_text = keep_until.map(wolverine_sqlite_format_utc);
        let ts_text = wolverine_sqlite_format_utc(now);
        let mut tx = pool.begin_with("BEGIN IMMEDIATE").await?;
        let res = sqlx::query(&format!(
            "INSERT OR IGNORE INTO {ready_q} (id, body, message_type, keep_until, timestamp)
             VALUES (?, ?, ?, ?, ?)"
        ))
        .bind(raw_id)
        .bind(body)
        .bind(message_type)
        .bind(keep_until_text)
        .bind(ts_text)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(res.rows_affected() > 0)
    }

    /// Schedules one binary Wolverine envelope in the exact 5-column
    /// `{prefix}_wolverine_queue_<name>_scheduled` table (omitting `keep_until`,
    /// formatting `execution_time` as `yyyy-MM-dd HH:mm:ss.fffffff`, `SQLITE-Q3`).
    pub async fn schedule(
        &self,
        pool: &SqlitePool,
        envelope: &Envelope,
        metadata: &WolverineMetadata,
        execution_time: DateTime<Utc>,
        now: DateTime<Utc>,
        media_override: Option<&str>,
    ) -> Result<WolverineSqliteEnqueueReceipt, WolverineSqliteError> {
        let mut out_meta = metadata.clone();
        if out_meta.destination.is_none() {
            out_meta.destination =
                Some(wolverine_sqlite_queue_uri(&self.config.queue_name, None)?.to_string());
        }
        out_meta.time_to_send = Some(execution_time);

        let wire_type = self
            .binding
            .aliases()
            .resolve_outgoing(envelope.contract(), envelope.version())?
            .to_owned();
        let body = self
            .binding
            .encode_binary_single(envelope, &out_meta, media_override)?;
        let id_text = wolverine_sqlite_format_uuid_queue(envelope.id());
        let exec_text = wolverine_sqlite_format_utc(execution_time);
        let ts_text = wolverine_sqlite_format_utc(now);

        let scheduled_q = quote_sqlite_ident(&self.scheduled_table)?;
        let mut tx = pool.begin_with("BEGIN IMMEDIATE").await?;
        let res = sqlx::query(&format!(
            "INSERT OR REPLACE INTO {scheduled_q} (id, body, message_type, execution_time, timestamp)
             VALUES (?, ?, ?, ?, ?)"
        ))
        .bind(&id_text)
        .bind(body)
        .bind(&wire_type)
        .bind(exec_text)
        .bind(ts_text)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;

        Ok(WolverineSqliteEnqueueReceipt {
            engine: WOLVERINE_SQLITE_ENGINE_TAG,
            oracle_mysql_credit: WOLVERINE_SQLITE_ORACLE_MYSQL_CREDIT,
            id: envelope.id(),
            id_text,
            message_type: wire_type,
            table: self.scheduled_table.clone(),
            inserted: res.rows_affected() > 0,
        })
    }

    /// Promotes due scheduled rows (`julianday(execution_time) <= julianday(now)`)
    /// into the ready table inside one `BEGIN IMMEDIATE` transaction, preserving
    /// exact implicit `rowid` tie order and skipping case-insensitive duplicate
    /// `lower(id)` rows already in the ready table (`SQLITE-Q3`).
    pub async fn promote_due_scheduled(
        &self,
        pool: &SqlitePool,
        now: DateTime<Utc>,
        limit: u32,
    ) -> Result<u64, WolverineSqliteError> {
        if !(1..=1000).contains(&limit) {
            return Err(WolverineSqliteError::Invalid(
                "promotion limit must be within 1..=1000",
            ));
        }
        let ready_q = quote_sqlite_ident(&self.ready_table)?;
        let scheduled_q = quote_sqlite_ident(&self.scheduled_table)?;
        let now_text = wolverine_sqlite_format_utc(now);
        let order_clause = if self.config.deterministic_ordering {
            "julianday(execution_time), rowid"
        } else {
            "julianday(execution_time)"
        };

        let mut tx = pool.begin_with("BEGIN IMMEDIATE").await?;
        let due: Vec<(String, Vec<u8>, String)> = sqlx::query_as(&format!(
            "SELECT id, body, message_type
             FROM {scheduled_q}
             WHERE julianday(execution_time) <= julianday(?)
               AND lower(id) NOT IN (SELECT lower(id) FROM {ready_q})
             ORDER BY {order_clause}
             LIMIT ?"
        ))
        .bind(&now_text)
        .bind(i64::from(limit))
        .fetch_all(&mut *tx)
        .await?;

        let mut promoted: u64 = 0;
        for (raw_id, body, message_type) in due {
            let normalized_id = raw_id.to_ascii_lowercase();
            let ins = sqlx::query(&format!(
                "INSERT OR IGNORE INTO {ready_q} (id, body, message_type, keep_until, timestamp)
                 VALUES (?, ?, ?, NULL, ?)"
            ))
            .bind(&normalized_id)
            .bind(body)
            .bind(&message_type)
            .bind(&now_text)
            .execute(&mut *tx)
            .await?;
            sqlx::query(&format!("DELETE FROM {scheduled_q} WHERE id = ?"))
                .bind(&raw_id)
                .execute(&mut *tx)
                .await?;
            if ins.rows_affected() > 0 {
                promoted += 1;
            }
        }
        tx.commit().await?;
        Ok(promoted)
    }

    /// Sweeps expired ready rows (`julianday(keep_until) < julianday(now)`)
    /// inside `BEGIN IMMEDIATE` without business effect (`SQLITE-Q1`).
    pub async fn delete_expired(
        &self,
        pool: &SqlitePool,
        now: DateTime<Utc>,
    ) -> Result<u64, WolverineSqliteError> {
        let ready_q = quote_sqlite_ident(&self.ready_table)?;
        let now_text = wolverine_sqlite_format_utc(now);
        let mut tx = pool.begin_with("BEGIN IMMEDIATE").await?;
        let res = sqlx::query(&format!(
            "DELETE FROM {ready_q}
             WHERE keep_until IS NOT NULL AND julianday(keep_until) < julianday(?)"
        ))
        .bind(now_text)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(res.rows_affected())
    }

    /// Atomically pops ready rows from `{prefix}_wolverine_queue_<name>` inside
    /// `store.begin()` (`BEGIN IMMEDIATE`), decodes `EnvelopeSerializer` binary
    /// `BLOB`, stages valid messages into Raddle `raddle_jobs` under configured
    /// trusted tenant/source/destination, and deletes settled rows by exact raw
    /// `id` in the same SQLite transaction (`SQLITE-Q2` `W→R`).
    pub async fn poll_into_raddle_inbox(
        &self,
        store: &Store,
        now: DateTime<Utc>,
        limit: u32,
        malformed_policy: WolverineSqliteMalformedPolicy,
    ) -> Result<WolverineSqlitePollReport, WolverineSqliteError> {
        if !(1..=256).contains(&limit) {
            return Err(WolverineSqliteError::Invalid(
                "poll limit must be within 1..=256",
            ));
        }
        let ready_q = quote_sqlite_ident(&self.ready_table)?;
        let order_clause = if self.config.deterministic_ordering {
            "julianday(timestamp), rowid"
        } else {
            "julianday(timestamp)"
        };

        let mut scope = store.begin().await?;
        let rows: Vec<(String, Vec<u8>, String, Option<String>)> = sqlx::query_as(&format!(
            "SELECT id, body, message_type, keep_until
             FROM {ready_q}
             ORDER BY {order_clause}
             LIMIT ?"
        ))
        .bind(i64::from(limit))
        .fetch_all(scope.connection())
        .await?;

        let delivery = Delivery::new(
            DeliveryKind::Local,
            self.config.trusted_destination.as_str(),
            now,
        );
        let mut report = WolverineSqlitePollReport {
            engine: WOLVERINE_SQLITE_ENGINE_TAG,
            oracle_mysql_credit: WOLVERINE_SQLITE_ORACLE_MYSQL_CREDIT,
            scanned: rows.len(),
            accepted: Vec::new(),
            expired_discarded: 0,
            controls_handled: 0,
            rejected: Vec::new(),
        };

        for (raw_id, body, row_message_type, keep_until_raw) in rows {
            if let Some(keep_text) = keep_until_raw.as_deref().filter(|s| !s.trim().is_empty()) {
                match wolverine_sqlite_parse_utc(keep_text) {
                    Ok(cutoff) if cutoff < now => {
                        delete_ready_row(scope.connection(), &ready_q, &raw_id).await?;
                        report.expired_discarded += 1;
                        continue;
                    }
                    Ok(_) => {}
                    Err(err) => match malformed_policy {
                        WolverineSqliteMalformedPolicy::DiscardAndRecord => {
                            delete_ready_row(scope.connection(), &ready_q, &raw_id).await?;
                            report.rejected.push(WolverineSqliteRejectedRow {
                                raw_id,
                                message_type: row_message_type,
                                reason: "malformed-keep-until",
                            });
                            continue;
                        }
                        WolverineSqliteMalformedPolicy::RollbackBatch => {
                            scope.mark_rollback_only();
                            return Err(err);
                        }
                    },
                }
            }

            let row_id = match wolverine_sqlite_parse_uuid_ci(&raw_id) {
                Ok(id) => id,
                Err(err) => match malformed_policy {
                    WolverineSqliteMalformedPolicy::DiscardAndRecord => {
                        delete_ready_row(scope.connection(), &ready_q, &raw_id).await?;
                        report.rejected.push(WolverineSqliteRejectedRow {
                            raw_id,
                            message_type: row_message_type,
                            reason: "invalid-sqlite-uuid",
                        });
                        continue;
                    }
                    WolverineSqliteMalformedPolicy::RollbackBatch => {
                        scope.mark_rollback_only();
                        return Err(err);
                    }
                },
            };

            let decoded = match self.binding.decode_binary_single(&body) {
                Ok(decoded) => decoded,
                Err(wire_err) => match malformed_policy {
                    WolverineSqliteMalformedPolicy::DiscardAndRecord => {
                        delete_ready_row(scope.connection(), &ready_q, &raw_id).await?;
                        report.rejected.push(WolverineSqliteRejectedRow {
                            raw_id,
                            message_type: row_message_type,
                            reason: classify_wire_error(wire_err),
                        });
                        continue;
                    }
                    WolverineSqliteMalformedPolicy::RollbackBatch => {
                        scope.mark_rollback_only();
                        return Err(WolverineSqliteError::Wire(wire_err));
                    }
                },
            };

            match decoded {
                WolverineDecoded::Message(wenv) => {
                    if row_id != wenv.envelope.id() {
                        match malformed_policy {
                            WolverineSqliteMalformedPolicy::DiscardAndRecord => {
                                delete_ready_row(scope.connection(), &ready_q, &raw_id).await?;
                                report.rejected.push(WolverineSqliteRejectedRow {
                                    raw_id,
                                    message_type: row_message_type,
                                    reason: "row-id-mismatch",
                                });
                                continue;
                            }
                            WolverineSqliteMalformedPolicy::RollbackBatch => {
                                scope.mark_rollback_only();
                                return Err(WolverineSqliteError::MalformedRow("row-id-mismatch"));
                            }
                        }
                    }

                    if let Some(frame_type) = wenv.metadata.message_type.as_deref()
                        && !row_message_type.is_empty()
                        && frame_type != row_message_type
                    {
                        match malformed_policy {
                            WolverineSqliteMalformedPolicy::DiscardAndRecord => {
                                delete_ready_row(scope.connection(), &ready_q, &raw_id).await?;
                                report.rejected.push(WolverineSqliteRejectedRow {
                                    raw_id,
                                    message_type: row_message_type,
                                    reason: "row-message-type-mismatch",
                                });
                                continue;
                            }
                            WolverineSqliteMalformedPolicy::RollbackBatch => {
                                scope.mark_rollback_only();
                                return Err(WolverineSqliteError::MalformedRow(
                                    "row-message-type-mismatch",
                                ));
                            }
                        }
                    }

                    let staged_job_ids = scope
                        .stage_received(
                            &self.config.trusted_source,
                            &self.config.trusted_tenant,
                            &wenv.envelope,
                            std::slice::from_ref(&delivery),
                        )
                        .await?;
                    delete_ready_row(scope.connection(), &ready_q, &raw_id).await?;
                    report.accepted.push(WolverineSqliteAcceptedMessage {
                        row_id,
                        raw_id,
                        envelope: wenv.envelope,
                        metadata: wenv.metadata,
                        staged_job_ids,
                    });
                }
                _ => {
                    delete_ready_row(scope.connection(), &ready_q, &raw_id).await?;
                    report.controls_handled += 1;
                }
            }
        }

        scope.commit(now).await?;
        Ok(report)
    }
}

async fn delete_ready_row(
    conn: &mut SqliteConnection,
    ready_q: &str,
    raw_id: &str,
) -> Result<(), WolverineSqliteError> {
    sqlx::query(&format!("DELETE FROM {ready_q} WHERE id = ?"))
        .bind(raw_id)
        .execute(conn)
        .await?;
    Ok(())
}

fn classify_wire_error(err: WolverineError) -> &'static str {
    match err {
        WolverineError::Limits => "limits-exceeded",
        WolverineError::Malformed => "malformed-binary",
        WolverineError::Unsupported => "unsupported-alias-or-media",
        WolverineError::Configuration => "configuration-error",
        WolverineError::Projection => "projection-error",
        WolverineError::UnsupportedProtection => "unsupported-protection",
        WolverineError::Reserved => "duplicate-reserved-header",
        WolverineError::UnallowlistedReplyUri => "unallowlisted-reply-uri",
        _ => "wire-rejected",
    }
}
