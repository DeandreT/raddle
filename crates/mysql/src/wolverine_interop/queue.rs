//! Bidirectional MariaDB 13.1.2 / `Wolverine.MySql` SQL-transport queue adapter
//! (`MDB-Q1..Q3`).
//!
//! Uses `CHAR(36)` UUID keys (`GuidFormat=Char36`), `LONGBLOB` `EnvelopeSerializer`
//! binary payloads, `DATETIME(6)` UTC timestamps (`UTC_TIMESTAMP(6)`), InnoDB
//! `FOR UPDATE SKIP LOCKED`, and `ON DUPLICATE KEY UPDATE` semantics.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use chrono::{DateTime, NaiveDateTime, Utc};
use raddle::wire::Envelope;
use raddle_serialization::wolverine::{
    WolverineDecoded, WolverineEndpointBinding, WolverineEnvelope, WolverineError,
    WolverineMetadata,
};
use sqlx::{MySqlConnection, MySqlPool};
use uuid::Uuid;

use super::{
    WOLVERINE_MYSQL_ENGINE_TAG, WOLVERINE_MYSQL_ORACLE_CREDIT, WolverineMySqlConfig,
    WolverineMySqlError, quote_mysql_ident, wolverine_mysql_datetime6_utc,
    wolverine_mysql_format_char36_uuid, wolverine_mysql_parse_char36_uuid,
    wolverine_mysql_queue_table_name, wolverine_mysql_queue_uri,
    wolverine_mysql_scheduled_table_name, wolverine_mysql_shorten_identifier,
};

/// Borrowed transactional callback invoked inside the same InnoDB transaction
/// that locks and deletes a dequeued `wolverine_queue_<name>` row (`MDB-Q2`).
///
/// Returning `Err` rolls back the entire InnoDB transaction so the queue row
/// remains visible for retry without duplicate effects.
pub type WolverineMySqlHandlerFuture<'conn> =
    Pin<Box<dyn Future<Output = Result<(), WolverineMySqlError>> + Send + 'conn>>;

/// Handling policy when a dequeued MariaDB queue row fails `CHAR(36)` UUID
/// parsing, binary decoding, alias lookup, or identity validation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WolverineMySqlMalformedPolicy {
    /// Delete the invalid row and record a payload-free rejection so healthy
    /// sibling rows continue processing.
    DiscardAndRecord,
    /// Abort and roll back the enclosing InnoDB transaction so the row stays in
    /// the queue table for rollback-recovery verification.
    RollbackBatch,
}

/// Preflight snapshot confirming a disposable MariaDB 13.1.2 instance with zero
/// Oracle MySQL credit (`oracle_mysql_credit=none`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WolverineMySqlPreflight {
    /// Engine receipt tag (`mariadb-13.1.2`).
    pub engine: &'static str,
    /// Explicit zero Oracle MySQL credit tag (`none`).
    pub oracle_mysql_credit: &'static str,
    /// Server `SELECT VERSION()` string.
    pub server_version: String,
}

/// Confirmed enqueue receipt for one ready or scheduled MariaDB transport row.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WolverineMySqlEnqueueReceipt {
    /// Engine receipt tag (`mariadb-13.1.2`).
    pub engine: &'static str,
    /// Explicit zero Oracle MySQL credit tag (`none`).
    pub oracle_mysql_credit: &'static str,
    /// Enqueued envelope identity.
    pub id: Uuid,
    /// Exact `CHAR(36)` ASCII key written into the queue table.
    pub id_char36: String,
    /// Wolverine wire `message_type` column value.
    pub message_type: String,
    /// Unquoted target table name inside `transport_database`.
    pub table: String,
    /// Whether a new row was inserted (`false` on duplicate `ON DUPLICATE KEY UPDATE id = id`).
    pub inserted: bool,
}

/// One decoded application message accepted from `wolverine_queue_<name>` (`MDB-Q2`).
#[derive(Clone, Debug)]
pub struct WolverineMySqlAcceptedMessage {
    /// Parsed non-nil UUID identity.
    pub row_id: Uuid,
    /// Exact `CHAR(36)` key observed on the transport row.
    pub row_id_char36: String,
    /// Canonical validated Raddle envelope.
    pub envelope: Envelope,
    /// Retained untrusted Wolverine wire metadata sidecar.
    pub metadata: WolverineMetadata,
}

/// Payload-free record of a malformed or unregistered MariaDB transport row.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WolverineMySqlRejectedRow {
    /// Raw `id` string observed on the transport row.
    pub raw_id: String,
    /// Untrusted `message_type` column observed on the row.
    pub message_type: String,
    /// Short payload-free refusal reason.
    pub reason: &'static str,
}

/// Bounded summary returned by one MariaDB transport poll sweep (`MDB-Q2`).
#[derive(Clone, Debug)]
pub struct WolverineMySqlPollReport {
    /// Engine receipt tag (`mariadb-13.1.2`).
    pub engine: &'static str,
    /// Explicit zero Oracle MySQL credit tag (`none`).
    pub oracle_mysql_credit: &'static str,
    /// Total rows locked and examined during this sweep.
    pub scanned: usize,
    /// Valid application messages settled with the callback or durable inbox write.
    pub accepted: Vec<WolverineMySqlAcceptedMessage>,
    /// Rows swept without business effect because `keep_until <= now`.
    pub expired_discarded: usize,
    /// Transport-level control/ack/failure-ack frames settled without app staging.
    pub controls_handled: usize,
    /// Malformed or unregistered rows rejected without stalling healthy siblings.
    pub rejected: Vec<WolverineMySqlRejectedRow>,
}

/// Opt-in bidirectional adapter for one Wolverine V6.62.0 MariaDB/MySQL SQL
/// transport queue (`wolverine_queue_<name>` + `_scheduled`).
#[derive(Clone)]
pub struct WolverineMySqlQueue {
    config: WolverineMySqlConfig,
    binding: Arc<WolverineEndpointBinding>,
    ready_table: String,
    scheduled_table: String,
}

impl WolverineMySqlQueue {
    /// Validates configuration and binds an explicit alias/codec endpoint.
    pub fn new(
        config: WolverineMySqlConfig,
        binding: Arc<WolverineEndpointBinding>,
    ) -> Result<Self, WolverineMySqlError> {
        config.validate()?;
        let ready_table = wolverine_mysql_queue_table_name(&config.queue_name)?;
        let scheduled_table = wolverine_mysql_scheduled_table_name(&config.queue_name)?;
        Ok(Self {
            config,
            binding,
            ready_table,
            scheduled_table,
        })
    }

    /// Borrows the validated queue configuration.
    pub fn config(&self) -> &WolverineMySqlConfig {
        &self.config
    }

    /// Borrows the shared Wolverine wire binding.
    pub fn binding(&self) -> &WolverineEndpointBinding {
        &self.binding
    }

    /// Returns the unquoted ready queue table name (`wolverine_queue_<name>`).
    pub fn ready_table(&self) -> &str {
        &self.ready_table
    }

    /// Returns the unquoted scheduled queue table name (`wolverine_queue_<name>_scheduled`).
    pub fn scheduled_table(&self) -> &str {
        &self.scheduled_table
    }

    /// Verifies that the connected server is MariaDB (`engine=mariadb-13.1.2`,
    /// `oracle_mysql_credit=none`) before any Phase 2 execution.
    pub async fn verify_mariadb_preflight(
        &self,
        pool: &MySqlPool,
    ) -> Result<WolverineMySqlPreflight, WolverineMySqlError> {
        let version: String = sqlx::query_scalar("SELECT VERSION()")
            .fetch_one(pool)
            .await?;
        if !version.to_ascii_lowercase().contains("mariadb") {
            return Err(WolverineMySqlError::EngineMismatch);
        }
        Ok(WolverineMySqlPreflight {
            engine: WOLVERINE_MYSQL_ENGINE_TAG,
            oracle_mysql_credit: WOLVERINE_MYSQL_ORACLE_CREDIT,
            server_version: version,
        })
    }

    /// Explicitly provisions ONLY Wolverine's transport queue tables inside
    /// `transport_database`, matching `Wolverine.MySql` V6.62.0 DDL (`CHAR(36)`,
    /// `LONGBLOB`, `DEFAULT (UTC_TIMESTAMP(6))`, optional `queue_order` with
    /// inline `UNIQUE KEY`). Never touches `raddle_app` or the 14 existing
    /// `crates/mysql/migrations/*.sql` files.
    pub async fn provision_transport_tables(
        &self,
        pool: &MySqlPool,
    ) -> Result<(), WolverineMySqlError> {
        let db_q = quote_mysql_ident(&self.config.transport_database)?;
        let ready_q = self.qualified_ready()?;
        let scheduled_q = self.qualified_scheduled()?;

        sqlx::query(&format!("CREATE DATABASE IF NOT EXISTS {db_q}"))
            .execute(pool)
            .await?;

        let (ready_order_col, scheduled_order_col) = if self.config.deterministic_ordering {
            let ready_uq = quote_mysql_ident(&wolverine_mysql_shorten_identifier(&format!(
                "uq_{}_queue_order",
                self.ready_table
            )))?;
            let sched_uq = quote_mysql_ident(&wolverine_mysql_shorten_identifier(&format!(
                "uq_{}_queue_order",
                self.scheduled_table
            )))?;
            (
                format!(
                    ",\n queue_order BIGINT NOT NULL AUTO_INCREMENT,\n UNIQUE KEY {ready_uq} (queue_order)"
                ),
                format!(
                    ",\n queue_order BIGINT NOT NULL AUTO_INCREMENT,\n UNIQUE KEY {sched_uq} (queue_order)"
                ),
            )
        } else {
            (String::new(), String::new())
        };

        sqlx::query(&format!(
            "CREATE TABLE IF NOT EXISTS {ready_q} (
                id CHAR(36) NOT NULL,
                body LONGBLOB NOT NULL,
                message_type VARCHAR(500) NOT NULL,
                keep_until DATETIME(6) NULL,
                timestamp DATETIME NULL DEFAULT (UTC_TIMESTAMP(6)){ready_order_col},
                PRIMARY KEY (id)
            ) ENGINE=InnoDB"
        ))
        .execute(pool)
        .await?;

        sqlx::query(&format!(
            "CREATE TABLE IF NOT EXISTS {scheduled_q} (
                id CHAR(36) NOT NULL,
                body LONGBLOB NOT NULL,
                message_type VARCHAR(500) NOT NULL,
                execution_time DATETIME(6) NOT NULL,
                keep_until DATETIME(6) NULL,
                timestamp DATETIME NULL DEFAULT (UTC_TIMESTAMP(6)){scheduled_order_col},
                PRIMARY KEY (id)
            ) ENGINE=InnoDB"
        ))
        .execute(pool)
        .await?;

        if self.config.deterministic_ordering {
            for (table_name, qualified_table) in [
                (self.ready_table.as_str(), ready_q.as_str()),
                (self.scheduled_table.as_str(), scheduled_q.as_str()),
            ] {
                let has_col: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM information_schema.COLUMNS
                     WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLUMN_NAME = 'queue_order'",
                )
                .bind(&self.config.transport_database)
                .bind(table_name)
                .fetch_one(pool)
                .await?;
                if has_col == 0 {
                    let uq_name = quote_mysql_ident(&wolverine_mysql_shorten_identifier(
                        &format!("uq_{table_name}_queue_order"),
                    ))?;
                    sqlx::query(&format!(
                        "ALTER TABLE {qualified_table}
                         ADD COLUMN queue_order BIGINT NOT NULL AUTO_INCREMENT,
                         ADD UNIQUE KEY {uq_name} (queue_order)"
                    ))
                    .execute(pool)
                    .await?;
                }
            }
        }

        Ok(())
    }

    /// Encodes `envelope` in Wolverine V6.62.0 `EnvelopeSerializer` binary format
    /// (`LONGBLOB`) with a `CHAR(36)` UUID key and inserts idempotently into
    /// `wolverine_queue_<name>` (`ON DUPLICATE KEY UPDATE id = id`, `MDB-Q1`).
    pub async fn send(
        &self,
        pool: &MySqlPool,
        envelope: &Envelope,
        metadata: &WolverineMetadata,
        media_override: Option<&str>,
    ) -> Result<WolverineMySqlEnqueueReceipt, WolverineMySqlError> {
        let mut out_meta = metadata.clone();
        if out_meta.destination.is_none() {
            out_meta.destination =
                Some(wolverine_mysql_queue_uri(&self.config.queue_name, None)?.to_string());
        }
        let keep_until = out_meta.keep_until.or(out_meta.deliver_by);
        out_meta.keep_until = keep_until;
        let keep_until_dt = keep_until.map(wolverine_mysql_datetime6_utc).transpose()?;

        let wire_type = self
            .binding
            .aliases()
            .resolve_outgoing(envelope.contract(), envelope.version())?
            .to_owned();
        let body = self
            .binding
            .encode_binary_single(envelope, &out_meta, media_override)?;
        let id_char36 = wolverine_mysql_format_char36_uuid(envelope.id());
        let ready_q = self.qualified_ready()?;

        let res = sqlx::query(&format!(
            "INSERT INTO {ready_q} (id, body, message_type, keep_until, timestamp)
             VALUES (?, ?, ?, ?, UTC_TIMESTAMP(6))
             ON DUPLICATE KEY UPDATE id = id"
        ))
        .bind(&id_char36)
        .bind(body)
        .bind(&wire_type)
        .bind(keep_until_dt)
        .execute(pool)
        .await?;

        // In MySQL/MariaDB, ON DUPLICATE KEY UPDATE id = id yields 1 on insert and 0 on unchanged duplicate.
        let inserted = res.rows_affected() == 1;
        Ok(WolverineMySqlEnqueueReceipt {
            engine: WOLVERINE_MYSQL_ENGINE_TAG,
            oracle_mysql_credit: WOLVERINE_MYSQL_ORACLE_CREDIT,
            id: envelope.id(),
            id_char36,
            message_type: wire_type,
            table: self.ready_table.clone(),
            inserted,
        })
    }

    /// Explicit negative-control injector writing raw `CHAR(36)`/malformed `id`,
    /// malformed `LONGBLOB`, unregistered alias, or expired `keep_until` into
    /// `wolverine_queue_<name>` without relaxing [`Self::send`].
    pub async fn send_raw_for_negative_control(
        &self,
        pool: &MySqlPool,
        raw_id: &str,
        message_type: &str,
        body: &[u8],
        keep_until: Option<DateTime<Utc>>,
    ) -> Result<bool, WolverineMySqlError> {
        if raw_id.is_empty()
            || raw_id.len() > 36
            || message_type.is_empty()
            || message_type.len() > 500
        {
            return Err(WolverineMySqlError::Invalid(
                "negative control requires bounded raw_id and message_type",
            ));
        }
        let keep_until_dt = keep_until.map(wolverine_mysql_datetime6_utc).transpose()?;
        let ready_q = self.qualified_ready()?;
        let res = sqlx::query(&format!(
            "INSERT INTO {ready_q} (id, body, message_type, keep_until, timestamp)
             VALUES (?, ?, ?, ?, UTC_TIMESTAMP(6))
             ON DUPLICATE KEY UPDATE id = id"
        ))
        .bind(raw_id)
        .bind(body)
        .bind(message_type)
        .bind(keep_until_dt)
        .execute(pool)
        .await?;
        Ok(res.rows_affected() == 1)
    }

    /// Schedules one binary Wolverine envelope in `wolverine_queue_<name>_scheduled`
    /// (`MDB-Q3`), matching `MySqlQueueSender` `ON DUPLICATE KEY UPDATE` upsert.
    pub async fn schedule(
        &self,
        pool: &MySqlPool,
        envelope: &Envelope,
        metadata: &WolverineMetadata,
        execution_time: DateTime<Utc>,
        media_override: Option<&str>,
    ) -> Result<WolverineMySqlEnqueueReceipt, WolverineMySqlError> {
        let mut out_meta = metadata.clone();
        if out_meta.destination.is_none() {
            out_meta.destination =
                Some(wolverine_mysql_queue_uri(&self.config.queue_name, None)?.to_string());
        }
        out_meta.time_to_send = Some(execution_time);
        let keep_until = out_meta.keep_until.or(out_meta.deliver_by);
        out_meta.keep_until = keep_until;

        let exec_dt = wolverine_mysql_datetime6_utc(execution_time)?;
        let keep_until_dt = keep_until.map(wolverine_mysql_datetime6_utc).transpose()?;
        let wire_type = self
            .binding
            .aliases()
            .resolve_outgoing(envelope.contract(), envelope.version())?
            .to_owned();
        let body = self
            .binding
            .encode_binary_single(envelope, &out_meta, media_override)?;
        let id_char36 = wolverine_mysql_format_char36_uuid(envelope.id());
        let scheduled_q = self.qualified_scheduled()?;

        let res = sqlx::query(&format!(
            "INSERT INTO {scheduled_q} (id, body, message_type, execution_time, keep_until, timestamp)
             VALUES (?, ?, ?, ?, ?, UTC_TIMESTAMP(6))
             ON DUPLICATE KEY UPDATE
                 body = VALUES(body),
                 message_type = VALUES(message_type),
                 keep_until = VALUES(keep_until),
                 execution_time = VALUES(execution_time)"
        ))
        .bind(&id_char36)
        .bind(body)
        .bind(&wire_type)
        .bind(exec_dt)
        .bind(keep_until_dt)
        .execute(pool)
        .await?;

        Ok(WolverineMySqlEnqueueReceipt {
            engine: WOLVERINE_MYSQL_ENGINE_TAG,
            oracle_mysql_credit: WOLVERINE_MYSQL_ORACLE_CREDIT,
            id: envelope.id(),
            id_char36,
            message_type: wire_type,
            table: self.scheduled_table.clone(),
            inserted: res.rows_affected() > 0,
        })
    }

    /// Promotes due scheduled rows (`execution_time <= UTC_TIMESTAMP(6)`) into
    /// the ready table inside one InnoDB transaction, preserving `queue_order`
    /// tie order when enabled (`MDB-Q3`).
    pub async fn promote_due_scheduled(
        &self,
        pool: &MySqlPool,
        limit: u32,
    ) -> Result<u64, WolverineMySqlError> {
        if !(1..=1000).contains(&limit) {
            return Err(WolverineMySqlError::Invalid(
                "promotion limit must be within 1..=1000",
            ));
        }
        let ready_q = self.qualified_ready()?;
        let scheduled_q = self.qualified_scheduled()?;
        let order_clause = if self.config.deterministic_ordering {
            "execution_time, queue_order"
        } else {
            "execution_time"
        };

        let mut tx = pool.begin().await?;
        let due: Vec<(String, Vec<u8>, String, Option<NaiveDateTime>)> = sqlx::query_as(&format!(
            "SELECT id, body, message_type, keep_until
             FROM {scheduled_q}
             WHERE execution_time <= UTC_TIMESTAMP(6)
               AND id NOT IN (SELECT id FROM {ready_q})
             ORDER BY {order_clause}
             LIMIT ?
             FOR UPDATE SKIP LOCKED"
        ))
        .bind(i64::from(limit))
        .fetch_all(&mut *tx)
        .await?;

        let mut promoted: u64 = 0;
        for (id_char36, body, message_type, keep_until) in due {
            let ins = sqlx::query(&format!(
                "INSERT INTO {ready_q} (id, body, message_type, keep_until, timestamp)
                 VALUES (?, ?, ?, ?, UTC_TIMESTAMP(6))
                 ON DUPLICATE KEY UPDATE id = id"
            ))
            .bind(&id_char36)
            .bind(body)
            .bind(&message_type)
            .bind(keep_until)
            .execute(&mut *tx)
            .await?;
            sqlx::query(&format!("DELETE FROM {scheduled_q} WHERE id = ?"))
                .bind(&id_char36)
                .execute(&mut *tx)
                .await?;
            if ins.rows_affected() == 1 {
                promoted += 1;
            }
        }
        tx.commit().await?;
        Ok(promoted)
    }

    /// Sweeps expired ready rows (`keep_until <= UTC_TIMESTAMP(6)`) without
    /// business effect (`MDB-Q3`).
    pub async fn delete_expired(&self, pool: &MySqlPool) -> Result<u64, WolverineMySqlError> {
        let ready_q = self.qualified_ready()?;
        let res = sqlx::query(&format!(
            "DELETE FROM {ready_q} WHERE keep_until IS NOT NULL AND keep_until <= UTC_TIMESTAMP(6)"
        ))
        .execute(pool)
        .await?;
        Ok(res.rows_affected())
    }

    /// Pops ready rows with `FOR UPDATE SKIP LOCKED`, validates `CHAR(36)` UUID
    /// and `LONGBLOB` binary `EnvelopeSerializer` frames, executes `on_message`
    /// on the same InnoDB transaction (for atomic witness + `raddle_app` custody),
    /// and deletes settled rows before commit (`MDB-Q2` `W→R`).
    pub async fn poll_batch<F>(
        &self,
        pool: &MySqlPool,
        now: DateTime<Utc>,
        limit: u32,
        malformed_policy: WolverineMySqlMalformedPolicy,
        on_message: F,
    ) -> Result<WolverineMySqlPollReport, WolverineMySqlError>
    where
        F: for<'conn> FnMut(
            &'conn mut MySqlConnection,
            &'conn WolverineEnvelope,
            &'conn WolverineMySqlConfig,
        ) -> WolverineMySqlHandlerFuture<'conn>,
    {
        self.poll_batch_with(pool, now, limit, malformed_policy, false, on_message)
            .await
    }

    /// Commits valid Wolverine deliveries directly into a provisioned Raddle native inbox.
    ///
    /// The store must select the configured Raddle database on the same MariaDB
    /// server as the Wolverine transport. Inbox custody and transport deletion
    /// commit in one InnoDB transaction. The binding uses the configured tenant
    /// and destination, never the wire tenant.
    ///
    /// Bind a [`crate::durable::Worker::for_native_queue`] to that same native
    /// queue to run its typed handlers in later transactions. No handler runs
    /// during intake and no separate native admission is needed.
    ///
    /// An identical envelope in the same tenant and destination is settled
    /// without reopening completed or dead-lettered work. A conflicting
    /// envelope or failed write rolls back the batch regardless of the
    /// malformed-wire policy.
    pub async fn poll_into_raddle_inbox(
        &self,
        store: &crate::Store,
        now: DateTime<Utc>,
        limit: u32,
        malformed_policy: WolverineMySqlMalformedPolicy,
    ) -> Result<WolverineMySqlPollReport, WolverineMySqlError> {
        self.poll_batch_with(
            &store.pool,
            now,
            limit,
            malformed_policy,
            true,
            |connection, message, config| {
                Box::pin(async move {
                    crate::outbox::NativeQueue::stage_ready(
                        connection,
                        &config.trusted_tenant,
                        &config.trusted_destination,
                        &message.envelope,
                    )
                    .await?;
                    Ok(())
                })
            },
        )
        .await
    }

    async fn poll_batch_with<F>(
        &self,
        pool: &MySqlPool,
        now: DateTime<Utc>,
        limit: u32,
        malformed_policy: WolverineMySqlMalformedPolicy,
        durable_inbox: bool,
        mut on_message: F,
    ) -> Result<WolverineMySqlPollReport, WolverineMySqlError>
    where
        F: for<'conn> FnMut(
            &'conn mut MySqlConnection,
            &'conn WolverineEnvelope,
            &'conn WolverineMySqlConfig,
        ) -> WolverineMySqlHandlerFuture<'conn>,
    {
        if !(1..=256).contains(&limit) {
            return Err(WolverineMySqlError::Invalid(
                "poll limit must be within 1..=256",
            ));
        }
        let now_naive = wolverine_mysql_datetime6_utc(now)?;
        let ready_q = self.qualified_ready()?;
        let order_clause = if self.config.deterministic_ordering {
            "timestamp, queue_order"
        } else {
            "timestamp"
        };

        let mut tx = pool.begin().await?;
        let rows: Vec<(String, Vec<u8>, String, Option<NaiveDateTime>)> = sqlx::query_as(&format!(
            "SELECT id, body, message_type, keep_until
             FROM {ready_q}
             ORDER BY {order_clause}
             LIMIT ?
             FOR UPDATE SKIP LOCKED"
        ))
        .bind(i64::from(limit))
        .fetch_all(&mut *tx)
        .await?;
        if durable_inbox {
            self.validate_inbox_transaction(&mut tx).await?;
        }

        let mut report = WolverineMySqlPollReport {
            engine: WOLVERINE_MYSQL_ENGINE_TAG,
            oracle_mysql_credit: WOLVERINE_MYSQL_ORACLE_CREDIT,
            scanned: rows.len(),
            accepted: Vec::new(),
            expired_discarded: 0,
            controls_handled: 0,
            rejected: Vec::new(),
        };

        for (raw_id, body, row_message_type, keep_until) in rows {
            if keep_until.is_some_and(|cutoff| cutoff <= now_naive) {
                delete_ready_row(&mut tx, &ready_q, &raw_id).await?;
                report.expired_discarded += 1;
                continue;
            }

            let row_id = match wolverine_mysql_parse_char36_uuid(&raw_id) {
                Ok(id) => id,
                Err(err) => match malformed_policy {
                    WolverineMySqlMalformedPolicy::DiscardAndRecord => {
                        delete_ready_row(&mut tx, &ready_q, &raw_id).await?;
                        report.rejected.push(WolverineMySqlRejectedRow {
                            raw_id,
                            message_type: row_message_type,
                            reason: "invalid-char36-uuid",
                        });
                        continue;
                    }
                    WolverineMySqlMalformedPolicy::RollbackBatch => return Err(err),
                },
            };

            let decoded = match self.binding.decode_binary_single(&body) {
                Ok(decoded) => decoded,
                Err(wire_err) => match malformed_policy {
                    WolverineMySqlMalformedPolicy::DiscardAndRecord => {
                        delete_ready_row(&mut tx, &ready_q, &raw_id).await?;
                        report.rejected.push(WolverineMySqlRejectedRow {
                            raw_id,
                            message_type: row_message_type,
                            reason: classify_wire_error(wire_err),
                        });
                        continue;
                    }
                    WolverineMySqlMalformedPolicy::RollbackBatch => {
                        return Err(WolverineMySqlError::Wire(wire_err));
                    }
                },
            };

            match decoded {
                WolverineDecoded::Message(wenv) => {
                    if row_id != wenv.envelope.id() {
                        match malformed_policy {
                            WolverineMySqlMalformedPolicy::DiscardAndRecord => {
                                delete_ready_row(&mut tx, &ready_q, &raw_id).await?;
                                report.rejected.push(WolverineMySqlRejectedRow {
                                    raw_id,
                                    message_type: row_message_type,
                                    reason: "row-id-mismatch",
                                });
                                continue;
                            }
                            WolverineMySqlMalformedPolicy::RollbackBatch => {
                                return Err(WolverineMySqlError::MalformedRow("row-id-mismatch"));
                            }
                        }
                    }

                    if let Some(frame_type) = wenv.metadata.message_type.as_deref()
                        && !row_message_type.is_empty()
                        && frame_type != row_message_type
                    {
                        match malformed_policy {
                            WolverineMySqlMalformedPolicy::DiscardAndRecord => {
                                delete_ready_row(&mut tx, &ready_q, &raw_id).await?;
                                report.rejected.push(WolverineMySqlRejectedRow {
                                    raw_id,
                                    message_type: row_message_type,
                                    reason: "row-message-type-mismatch",
                                });
                                continue;
                            }
                            WolverineMySqlMalformedPolicy::RollbackBatch => {
                                return Err(WolverineMySqlError::MalformedRow(
                                    "row-message-type-mismatch",
                                ));
                            }
                        }
                    }

                    on_message(&mut tx, &wenv, &self.config).await?;
                    delete_ready_row(&mut tx, &ready_q, &raw_id).await?;
                    report.accepted.push(WolverineMySqlAcceptedMessage {
                        row_id,
                        row_id_char36: raw_id,
                        envelope: wenv.envelope,
                        metadata: wenv.metadata,
                    });
                }
                _ => {
                    delete_ready_row(&mut tx, &ready_q, &raw_id).await?;
                    report.controls_handled += 1;
                }
            }
        }

        tx.commit().await?;
        Ok(report)
    }

    async fn validate_inbox_transaction(
        &self,
        connection: &mut MySqlConnection,
    ) -> Result<(), WolverineMySqlError> {
        let database: Option<String> = sqlx::query_scalar("SELECT DATABASE()")
            .fetch_one(&mut *connection)
            .await?;
        if database.as_deref() != Some(self.config.raddle_database.as_str()) {
            return Err(WolverineMySqlError::Invalid(
                "store must select the configured raddle database",
            ));
        }
        // The transport read already holds its metadata lock. Lock the native
        // table's definition too without opening an InnoDB read snapshot.
        sqlx::query("SELECT 1 FROM raddle_mysql_native_queue_items LIMIT 0 FOR UPDATE")
            .execute(&mut *connection)
            .await?;
        let innodb_tables: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM information_schema.TABLES WHERE ENGINE='InnoDB'
               AND ((BINARY TABLE_SCHEMA=? AND BINARY TABLE_NAME=?)
                 OR (BINARY TABLE_SCHEMA=? AND BINARY TABLE_NAME='raddle_mysql_native_queue_items'))",
        )
        .bind(&self.config.transport_database)
        .bind(&self.ready_table)
        .bind(&self.config.raddle_database)
        .fetch_one(connection)
        .await?;
        if innodb_tables != 2 {
            return Err(WolverineMySqlError::Invalid(
                "transport queue and raddle inbox must both use InnoDB",
            ));
        }
        Ok(())
    }

    fn qualified_ready(&self) -> Result<String, WolverineMySqlError> {
        Ok(format!(
            "{}.{}",
            quote_mysql_ident(&self.config.transport_database)?,
            quote_mysql_ident(&self.ready_table)?
        ))
    }

    fn qualified_scheduled(&self) -> Result<String, WolverineMySqlError> {
        Ok(format!(
            "{}.{}",
            quote_mysql_ident(&self.config.transport_database)?,
            quote_mysql_ident(&self.scheduled_table)?
        ))
    }
}

async fn delete_ready_row(
    conn: &mut MySqlConnection,
    ready_q: &str,
    raw_id: &str,
) -> Result<(), WolverineMySqlError> {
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

#[cfg(test)]
#[path = "ingress_tests.rs"]
mod ingress_tests;
