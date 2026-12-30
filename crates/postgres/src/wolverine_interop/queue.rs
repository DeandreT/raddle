//! Bidirectional PostgreSQL SQL-transport queue adapter (`PG-Q1..Q3`).
//!
//! Targets Wolverine V6.62.0's `wolverine_queue_<name>` and
//! `wolverine_queue_<name>_scheduled` tables with `EnvelopeSerializer` binary
//! `bytea` payloads, `FOR UPDATE SKIP LOCKED` dequeue, `queue_order`
//! deterministic tie ordering, and `pg_notify('wolverine_queue_wakeup', ...)`.
//!
//! The V7.4.4 layout default applies to newly provisioned tables. Readers
//! use timestamp order for both tables if either table is legacy. Each queue
//! shares the detected layout with its clones, keyed by SQLx pool options.
//! A separate application pool resolves its own layout on first use.

use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use chrono::{DateTime, Utc};
use raddle::wire::Envelope;
use raddle_serialization::wolverine::{
    WolverineDecoded, WolverineEndpointBinding, WolverineError, WolverineMetadata,
};
use sqlx::postgres::{PgConnectOptions, PgListener, PgPoolOptions};
use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

use crate::{Delivery, DeliveryKind, Store};

use super::{
    WOLVERINE_PG_ENGINE_TAG, WOLVERINE_PG_ORACLE_MYSQL_CREDIT, WOLVERINE_PG_WAKEUP_CHANNEL,
    WolverinePgConfig, WolverinePgError, quote_pg_ident, wolverine_pg_queue_table_name,
    wolverine_pg_queue_uri, wolverine_pg_scheduled_table_name, wolverine_pg_shorten_identifier,
    wolverine_pg_wakeup_payload,
};

/// Handling policy when a dequeued queue row fails binary decoding, alias
/// lookup, or identity validation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WolverinePgMalformedPolicy {
    /// Remove the unreadable/unregistered row and record a payload-free
    /// rejection so healthy sibling rows continue draining without poisoning.
    DiscardAndRecord,
    /// Abort and roll back the enclosing transaction so the row stays in the
    /// transport table for crash/rollback recovery verification.
    RollbackBatch,
}

/// Confirmed enqueue receipt for one ready or scheduled PostgreSQL transport row.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WolverinePgEnqueueReceipt {
    /// Engine receipt tag (`postgresql-18.7`).
    pub engine: &'static str,
    /// Non-MySQL `oracle_mysql_credit` tag (`n/a`).
    pub oracle_mysql_credit: &'static str,
    /// Enqueued envelope identity (`id uuid`).
    pub id: Uuid,
    /// Wolverine wire `message_type` column value.
    pub message_type: String,
    /// Unquoted target table name inside `transport_schema`.
    pub table: String,
    /// Whether a new row was inserted (`false` on duplicate `ON CONFLICT (id) DO NOTHING`).
    pub inserted: bool,
    /// Whether `pg_notify('wolverine_queue_wakeup', ...)` was emitted in the transaction.
    pub notified: bool,
}

/// One decoded application message accepted from `wolverine_queue_<name>` and
/// staged atomically into Raddle custody under configured trusted origin.
#[derive(Clone, Debug)]
pub struct WolverinePgAcceptedMessage {
    /// Primary key `id` from the transport queue row.
    pub row_id: Uuid,
    /// Canonical validated Raddle envelope staged into `raddle_jobs`.
    pub envelope: Envelope,
    /// Retained untrusted Wolverine wire metadata sidecar.
    pub metadata: WolverineMetadata,
    /// Job identities committed in `raddle_jobs` for this message.
    pub staged_job_ids: Vec<Uuid>,
}

/// Payload-free record of a malformed or unregistered transport row rejected
/// during a poll sweep.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WolverinePgRejectedRow {
    /// Primary key `id` from the transport queue row.
    pub row_id: Uuid,
    /// Untrusted `message_type` column observed on the row.
    pub message_type: String,
    /// Short payload-free refusal reason.
    pub reason: &'static str,
}

/// Bounded summary returned by one PostgreSQL transport poll sweep.
#[derive(Clone, Debug)]
pub struct WolverinePgPollReport {
    /// Engine receipt tag (`postgresql-18.7`).
    pub engine: &'static str,
    /// Non-MySQL `oracle_mysql_credit` tag (`n/a`).
    pub oracle_mysql_credit: &'static str,
    /// Total rows locked and examined during this sweep.
    pub scanned: usize,
    /// Application messages decoded and atomically staged into Raddle custody.
    pub accepted: Vec<WolverinePgAcceptedMessage>,
    /// Rows swept without business effect because `keep_until <= now`.
    pub expired_discarded: usize,
    /// Transport-level control/ack/failure-ack frames settled without app staging.
    pub controls_handled: usize,
    /// Malformed or unregistered rows rejected without stalling healthy siblings.
    pub rejected: Vec<WolverinePgRejectedRow>,
}

/// Dedicated `LISTEN wolverine_queue_wakeup` session for one PostgreSQL queue.
pub struct WolverinePgWakeup {
    options: PgConnectOptions,
    expected_payload: String,
    listener: Option<PgListener>,
}

impl WolverinePgWakeup {
    async fn connect(&mut self) -> Result<(), sqlx::Error> {
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect_lazy_with(self.options.clone());
        let mut listener = PgListener::connect_with(&pool).await?;
        listener.eager_reconnect(false);
        listener.listen(WOLVERINE_PG_WAKEUP_CHANNEL).await?;
        self.listener = Some(listener);
        Ok(())
    }

    /// Waits up to `interval` for a matching wakeup notification on
    /// `wolverine_queue_wakeup`. Callers must still poll on `Ok(false)` or
    /// after session drops so delivery never depends solely on `LISTEN`.
    pub async fn wait(&mut self, interval: Duration) -> Result<bool, WolverinePgError> {
        let deadline = tokio::time::Instant::now() + interval;
        loop {
            let Some(remaining) = deadline.checked_duration_since(tokio::time::Instant::now())
            else {
                return Ok(false);
            };
            let receive = async {
                if self.listener.is_none() {
                    self.connect().await?;
                }
                let listener = self.listener.as_mut().ok_or(sqlx::Error::PoolClosed)?;
                listener.try_recv().await
            };
            match tokio::time::timeout(remaining, receive).await {
                Ok(Ok(Some(notification))) => {
                    if notification.payload() == self.expected_payload.as_str() {
                        return Ok(true);
                    }
                }
                Ok(Ok(None)) => {
                    self.listener = None;
                    return Ok(false);
                }
                Ok(Err(error)) => {
                    self.listener = None;
                    return Err(error.into());
                }
                Err(_) => return Ok(false),
            }
        }
    }
}

/// Opt-in bidirectional adapter for one Wolverine V6.62.0 PostgreSQL SQL
/// transport queue (`wolverine_queue_<name>` + `_scheduled`).
#[derive(Clone)]
pub struct WolverinePgQueue {
    config: WolverinePgConfig,
    binding: Arc<WolverineEndpointBinding>,
    ready_table: String,
    scheduled_table: String,
    wakeup_payload: String,
    layouts: Arc<Mutex<Layouts>>,
}

#[derive(Default)]
struct Layouts {
    generation: u64,
    pools: Vec<PoolLayout>,
}

impl Layouts {
    fn publish(&mut self, generation: u64, layout: PoolLayout, provisioned: bool) {
        let current = self.generation == generation;
        if provisioned {
            // Commits can resume out of order. Always invalidate, but if a
            // competing commit published first, let the next reader resolve it.
            self.generation = self.generation.wrapping_add(1);
            self.pools.clear();
        }
        if current {
            self.pools
                .retain(|l| l.options.strong_count() > 0 && !l.options.ptr_eq(&layout.options));
            self.pools.push(layout);
        }
    }
}

struct PoolLayout {
    options: Weak<PgConnectOptions>,
    ordered: bool,
}

#[test]
fn late_legacy_detection_and_provision_cannot_restore_stale_layouts() {
    let inbox = Arc::new(PgConnectOptions::new());
    let base = Arc::new(PgConnectOptions::new());
    let legacy = || PoolLayout {
        options: Arc::downgrade(&inbox),
        ordered: false,
    };
    let mut layouts = Layouts::default();
    let before = layouts.generation;
    layouts.publish(
        before,
        PoolLayout {
            options: Arc::downgrade(&base),
            ordered: true,
        },
        true,
    );
    layouts.publish(before, legacy(), false);
    assert_eq!(layouts.pools.len(), 1);
    assert!(layouts.pools[0].ordered);
    let during = layouts.generation;
    layouts.publish(before, legacy(), true);
    layouts.publish(during, legacy(), false);
    assert!(layouts.pools.is_empty());
}

impl WolverinePgQueue {
    /// Validates configuration and binds an explicit alias/codec endpoint.
    pub fn new(
        config: WolverinePgConfig,
        binding: Arc<WolverineEndpointBinding>,
    ) -> Result<Self, WolverinePgError> {
        config.validate()?;
        let ready_table = wolverine_pg_queue_table_name(&config.queue_name)?;
        let scheduled_table = wolverine_pg_scheduled_table_name(&config.queue_name)?;
        let wakeup_payload =
            wolverine_pg_wakeup_payload(&config.transport_schema, &config.queue_name)?;
        Ok(Self {
            config,
            binding,
            ready_table,
            scheduled_table,
            wakeup_payload,
            layouts: Arc::default(),
        })
    }

    /// Borrows the validated queue configuration.
    pub fn config(&self) -> &WolverinePgConfig {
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

    /// Returns the exact `pg_notify('wolverine_queue_wakeup', ...)` payload string.
    pub fn wakeup_payload(&self) -> &str {
        &self.wakeup_payload
    }

    /// Explicitly provisions ONLY Wolverine's transport queue tables inside
    /// `transport_schema`, never touching `raddle_*` tables or SQLx migrations.
    /// Existing tables are left untouched, even with `with_deterministic_ordering(true)`.
    /// Reprovision or rebind readers after out-of-band layout changes.
    pub async fn provision_transport_tables(&self, pool: &PgPool) -> Result<(), WolverinePgError> {
        self.provision(pool, false).await
    }

    /// Explicitly upgrade this queue's ready and scheduled tables in one transaction.
    /// Adding an identity can rewrite a populated table under an exclusive lock.
    /// Existing rows survive, but their original tie order cannot be recovered.
    /// Missing tables are created. This handle and its clones refresh their layout;
    /// reprovision other readers to pick up the upgrade.
    pub async fn upgrade_transport_ordering(&self, pool: &PgPool) -> Result<(), WolverinePgError> {
        if !self.config.deterministic_ordering {
            return Err(WolverinePgError::Invalid(
                "enable deterministic ordering before upgrading transport tables",
            ));
        }
        self.provision(pool, true).await
    }

    async fn provision(&self, pool: &PgPool, upgrade: bool) -> Result<(), WolverinePgError> {
        let schema_q = quote_pg_ident(&self.config.transport_schema)?;
        let ready_q = self.qualified_ready()?;
        let scheduled_q = self.qualified_scheduled()?;

        let mut tx = pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
            .bind(format!("raddle.wolverine_queue:{schema_q}"))
            .execute(&mut *tx)
            .await?;
        sqlx::query(&format!("CREATE SCHEMA IF NOT EXISTS {schema_q}"))
            .execute(&mut *tx)
            .await?;
        let ordered = self.config.deterministic_ordering;
        for (name, table, time, extra) in [
            (&self.ready_table, &ready_q, "timestamp", ""),
            (
                &self.scheduled_table,
                &scheduled_q,
                "execution_time",
                "execution_time timestamptz NOT NULL,",
            ),
        ] {
            let exists =
                sqlx::query_scalar::<_, bool>("SELECT pg_catalog.to_regclass($1) IS NOT NULL")
                    .bind(table)
                    .fetch_one(&mut *tx)
                    .await?;
            if exists {
                if !upgrade {
                    continue;
                }
                sqlx::query(&format!(
                    "ALTER TABLE {table} ADD COLUMN IF NOT EXISTS queue_order bigint GENERATED ALWAYS AS IDENTITY"
                ))
                .execute(&mut *tx)
                .await?;
            } else {
                let identity = if ordered {
                    ", queue_order bigint GENERATED ALWAYS AS IDENTITY"
                } else {
                    ""
                };
                sqlx::query(&format!(
                    "CREATE TABLE {table} (
                        id uuid PRIMARY KEY, body bytea NOT NULL, message_type text NOT NULL,
                        {extra} keep_until timestamptz NULL, timestamp timestamptz DEFAULT now(){identity}
                    )"
                ))
                .execute(&mut *tx)
                .await?;
            }
            for (suffix, tie) in [("", ""), ("_queue_order", ", queue_order")] {
                if !ordered && !tie.is_empty() {
                    continue;
                }
                let index = quote_pg_ident(&wolverine_pg_shorten_identifier(&format!(
                    "idx_{name}_{time}{suffix}"
                )))?;
                sqlx::query(&format!(
                    "CREATE INDEX IF NOT EXISTS {index} ON {table} ({time}{tie})"
                ))
                .execute(&mut *tx)
                .await?;
            }
        }
        let generation = self
            .layouts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .generation;
        let use_order = upgrade || (ordered && self.detect_ordering(&mut tx).await?.0);
        tx.commit().await?;
        if ordered {
            self.remember_layout(pool, use_order, generation, true);
        }
        Ok(())
    }

    // Wolverine selects a single reader mode for the pair. A newly rebuilt
    // partner cannot confer its identity column on the surviving legacy table.
    async fn detect_ordering(
        &self,
        conn: &mut PgConnection,
    ) -> Result<(bool, bool), WolverinePgError> {
        Ok(sqlx::query_as(
            "SELECT count(a.attname) = count(*), count(*) = 2
             FROM pg_catalog.pg_class c
             LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid=c.oid
                 AND a.attname='queue_order' AND NOT a.attisdropped
             WHERE c.oid IN (pg_catalog.to_regclass($1), pg_catalog.to_regclass($2))",
        )
        .bind(self.qualified_ready()?)
        .bind(self.qualified_scheduled()?)
        .fetch_one(conn)
        .await?)
    }

    fn remember_layout(&self, pool: &PgPool, ordered: bool, generation: u64, provisioned: bool) {
        let options = Arc::downgrade(&pool.connect_options());
        let mut layouts = self.layouts.lock().unwrap_or_else(|e| e.into_inner());
        layouts.publish(generation, PoolLayout { options, ordered }, provisioned);
    }

    async fn uses_ordering(
        &self,
        pool: &PgPool,
        conn: &mut PgConnection,
    ) -> Result<bool, WolverinePgError> {
        if !self.config.deterministic_ordering {
            return Ok(false);
        }
        let options = Arc::downgrade(&pool.connect_options());
        let generation = {
            let layouts = self.layouts.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(layout) = layouts.pools.iter().find(|l| l.options.ptr_eq(&options)) {
                return Ok(layout.ordered);
            }
            layouts.generation
        };
        let (ordered, complete) = self.detect_ordering(conn).await?;
        if complete {
            self.remember_layout(pool, ordered, generation, false);
        }
        Ok(ordered)
    }

    /// Encodes `envelope` in Wolverine V6.62.0 `EnvelopeSerializer` binary format
    /// and inserts into `wolverine_queue_<name>` (`R→W`), emitting
    /// `pg_notify('wolverine_queue_wakeup', ...)` when enabled (`PG-Q1`).
    pub async fn send(
        &self,
        pool: &PgPool,
        envelope: &Envelope,
        metadata: &WolverineMetadata,
        media_override: Option<&str>,
    ) -> Result<WolverinePgEnqueueReceipt, WolverinePgError> {
        let mut out_meta = metadata.clone();
        if out_meta.destination.is_none() {
            out_meta.destination =
                Some(wolverine_pg_queue_uri(&self.config.queue_name, None)?.to_string());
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

        let ready_q = self.qualified_ready()?;
        let mut tx = pool.begin().await?;
        let res = sqlx::query(&format!(
            "INSERT INTO {ready_q} (id, body, message_type, keep_until, timestamp)
             VALUES ($1, $2, $3, $4, now())
             ON CONFLICT (id) DO NOTHING"
        ))
        .bind(envelope.id())
        .bind(body)
        .bind(&wire_type)
        .bind(keep_until)
        .execute(&mut *tx)
        .await?;
        let inserted = res.rows_affected() > 0;
        let notified = if inserted && self.config.queue_notifications {
            self.emit_notify(&mut tx).await?;
            true
        } else {
            false
        };
        tx.commit().await?;

        Ok(WolverinePgEnqueueReceipt {
            engine: WOLVERINE_PG_ENGINE_TAG,
            oracle_mysql_credit: WOLVERINE_PG_ORACLE_MYSQL_CREDIT,
            id: envelope.id(),
            message_type: wire_type,
            table: self.ready_table.clone(),
            inserted,
            notified,
        })
    }

    /// Explicit negative-control injector writing raw bytes (e.g. malformed
    /// binary, trailing byte, unregistered alias, or expired `keep_until`) into
    /// `wolverine_queue_<name>` without relaxing [`Self::send`].
    pub async fn send_raw_for_negative_control(
        &self,
        pool: &PgPool,
        id: Uuid,
        message_type: &str,
        body: &[u8],
        keep_until: Option<DateTime<Utc>>,
    ) -> Result<bool, WolverinePgError> {
        if id.is_nil() || message_type.is_empty() || message_type.len() > 512 {
            return Err(WolverinePgError::Invalid(
                "negative control requires non-nil id and bounded message_type",
            ));
        }
        let ready_q = self.qualified_ready()?;
        let mut tx = pool.begin().await?;
        let res = sqlx::query(&format!(
            "INSERT INTO {ready_q} (id, body, message_type, keep_until, timestamp)
             VALUES ($1, $2, $3, $4, now())
             ON CONFLICT (id) DO NOTHING"
        ))
        .bind(id)
        .bind(body)
        .bind(message_type)
        .bind(keep_until)
        .execute(&mut *tx)
        .await?;
        let inserted = res.rows_affected() > 0;
        if inserted && self.config.queue_notifications {
            self.emit_notify(&mut tx).await?;
        }
        tx.commit().await?;
        Ok(inserted)
    }

    /// Schedules one binary Wolverine envelope in `wolverine_queue_<name>_scheduled`
    /// (`PG-Q3`), preserving `ON CONFLICT (id) DO UPDATE` semantics matching
    /// `PostgresqlQueueSender`.
    pub async fn schedule(
        &self,
        pool: &PgPool,
        envelope: &Envelope,
        metadata: &WolverineMetadata,
        execution_time: DateTime<Utc>,
        media_override: Option<&str>,
    ) -> Result<WolverinePgEnqueueReceipt, WolverinePgError> {
        let mut out_meta = metadata.clone();
        if out_meta.destination.is_none() {
            out_meta.destination =
                Some(wolverine_pg_queue_uri(&self.config.queue_name, None)?.to_string());
        }
        out_meta.time_to_send = Some(execution_time);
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

        let scheduled_q = self.qualified_scheduled()?;
        let mut tx = pool.begin().await?;
        let res = sqlx::query(&format!(
            "INSERT INTO {scheduled_q} (id, body, message_type, execution_time, keep_until, timestamp)
             VALUES ($1, $2, $3, $4, $5, now())
             ON CONFLICT (id) DO UPDATE SET
                 body = EXCLUDED.body,
                 message_type = EXCLUDED.message_type,
                 execution_time = EXCLUDED.execution_time,
                 keep_until = EXCLUDED.keep_until"
        ))
        .bind(envelope.id())
        .bind(body)
        .bind(&wire_type)
        .bind(execution_time)
        .bind(keep_until)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;

        Ok(WolverinePgEnqueueReceipt {
            engine: WOLVERINE_PG_ENGINE_TAG,
            oracle_mysql_credit: WOLVERINE_PG_ORACLE_MYSQL_CREDIT,
            id: envelope.id(),
            message_type: wire_type,
            table: self.scheduled_table.clone(),
            inserted: res.rows_affected() > 0,
            notified: false,
        })
    }

    /// Promotes due rows (`execution_time <= now()`) from `_scheduled` into the
    /// ready queue using Wolverine's atomic CTE, skipping IDs already in the
    /// ready table and preserving `queue_order` tie order when configured (`PG-Q3`).
    pub async fn promote_due_scheduled(
        &self,
        pool: &PgPool,
        limit: u32,
    ) -> Result<u64, WolverinePgError> {
        if !(1..=1000).contains(&limit) {
            return Err(WolverinePgError::Invalid(
                "promotion limit must be within 1..=1000",
            ));
        }
        let ready_q = self.qualified_ready()?;
        let scheduled_q = self.qualified_scheduled()?;
        let mut tx = pool.begin().await?;
        let (order_clause, returning_extra) = if self.uses_ordering(pool, &mut tx).await? {
            ("execution_time, queue_order", ", queue_order")
        } else {
            ("execution_time", "")
        };

        let res = sqlx::query(&format!(
            "WITH due AS (
                DELETE FROM {scheduled_q}
                WHERE ctid IN (
                    SELECT ctid FROM {scheduled_q}
                    WHERE execution_time <= now()
                      AND id NOT IN (SELECT id FROM {ready_q})
                    ORDER BY {order_clause}
                    LIMIT $1
                    FOR UPDATE SKIP LOCKED
                )
                RETURNING id, body, message_type, keep_until, execution_time{returning_extra}
            )
            INSERT INTO {ready_q} (id, body, message_type, keep_until, timestamp)
            SELECT id, body, message_type, keep_until, now()
            FROM due
            ORDER BY {order_clause}
            ON CONFLICT (id) DO NOTHING"
        ))
        .bind(i64::from(limit))
        .execute(&mut *tx)
        .await?;
        let promoted = res.rows_affected();
        if promoted > 0 && self.config.queue_notifications {
            self.emit_notify(&mut tx).await?;
        }
        tx.commit().await?;
        Ok(promoted)
    }

    /// Sweeps expired ready rows (`keep_until <= now()`) without business effect.
    pub async fn delete_expired(&self, pool: &PgPool) -> Result<u64, WolverinePgError> {
        let ready_q = self.qualified_ready()?;
        let res = sqlx::query(&format!(
            "DELETE FROM {ready_q} WHERE keep_until IS NOT NULL AND keep_until <= now()"
        ))
        .execute(pool)
        .await?;
        Ok(res.rows_affected())
    }

    /// Atomically pops ready Wolverine rows (`FOR UPDATE SKIP LOCKED`), decodes
    /// `EnvelopeSerializer` binary `bytea`, stages valid messages into Raddle
    /// custody (`raddle_jobs`) under the locally configured trusted tenant and
    /// destination (ignoring untrusted wire `tenant-id`), and deletes settled
    /// queue rows inside the same PostgreSQL transaction (`PG-Q2` `W→R`).
    pub async fn poll_into_raddle_inbox(
        &self,
        store: &Store,
        now: DateTime<Utc>,
        limit: u32,
        malformed_policy: WolverinePgMalformedPolicy,
    ) -> Result<WolverinePgPollReport, WolverinePgError> {
        if !(1..=256).contains(&limit) {
            return Err(WolverinePgError::Invalid(
                "poll limit must be within 1..=256",
            ));
        }
        let ready_q = self.qualified_ready()?;
        let mut scope = store.begin().await?;
        let order_clause = if self.uses_ordering(&store.pool, scope.connection()).await? {
            "timestamp, queue_order"
        } else {
            "timestamp"
        };

        type RawQueueRow = (Uuid, Vec<u8>, String, Option<DateTime<Utc>>);
        let rows: Vec<RawQueueRow> = sqlx::query_as(&format!(
            "SELECT id, body, message_type, keep_until
             FROM {ready_q}
             ORDER BY {order_clause}
             LIMIT $1
             FOR UPDATE SKIP LOCKED"
        ))
        .bind(i64::from(limit))
        .fetch_all(scope.connection())
        .await?;

        let delivery = Delivery::new(
            DeliveryKind::Local,
            self.config.trusted_destination.as_str(),
            now,
        );
        let mut report = WolverinePgPollReport {
            engine: WOLVERINE_PG_ENGINE_TAG,
            oracle_mysql_credit: WOLVERINE_PG_ORACLE_MYSQL_CREDIT,
            scanned: rows.len(),
            accepted: Vec::new(),
            expired_discarded: 0,
            controls_handled: 0,
            rejected: Vec::new(),
        };

        for (row_id, body, row_message_type, keep_until) in rows {
            if keep_until.is_some_and(|cutoff| cutoff <= now) {
                delete_ready_row(scope.connection(), &ready_q, row_id).await?;
                report.expired_discarded += 1;
                continue;
            }

            let decoded = match self.binding.decode_binary_single(&body) {
                Ok(decoded) => decoded,
                Err(wire_err) => match malformed_policy {
                    WolverinePgMalformedPolicy::DiscardAndRecord => {
                        delete_ready_row(scope.connection(), &ready_q, row_id).await?;
                        report.rejected.push(WolverinePgRejectedRow {
                            row_id,
                            message_type: row_message_type,
                            reason: classify_wire_error(wire_err),
                        });
                        continue;
                    }
                    WolverinePgMalformedPolicy::RollbackBatch => {
                        scope.mark_rollback_only();
                        return Err(WolverinePgError::Wire(wire_err));
                    }
                },
            };

            match decoded {
                WolverineDecoded::Message(wenv) => {
                    if row_id != wenv.envelope.id() {
                        match malformed_policy {
                            WolverinePgMalformedPolicy::DiscardAndRecord => {
                                delete_ready_row(scope.connection(), &ready_q, row_id).await?;
                                report.rejected.push(WolverinePgRejectedRow {
                                    row_id,
                                    message_type: row_message_type,
                                    reason: "row-id-mismatch",
                                });
                                continue;
                            }
                            WolverinePgMalformedPolicy::RollbackBatch => {
                                scope.mark_rollback_only();
                                return Err(WolverinePgError::MalformedRow("row-id-mismatch"));
                            }
                        }
                    }

                    if let Some(frame_type) = wenv.metadata.message_type.as_deref()
                        && !row_message_type.is_empty()
                        && frame_type != row_message_type
                    {
                        match malformed_policy {
                            WolverinePgMalformedPolicy::DiscardAndRecord => {
                                delete_ready_row(scope.connection(), &ready_q, row_id).await?;
                                report.rejected.push(WolverinePgRejectedRow {
                                    row_id,
                                    message_type: row_message_type,
                                    reason: "row-message-type-mismatch",
                                });
                                continue;
                            }
                            WolverinePgMalformedPolicy::RollbackBatch => {
                                scope.mark_rollback_only();
                                return Err(WolverinePgError::MalformedRow(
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
                    delete_ready_row(scope.connection(), &ready_q, row_id).await?;
                    report.accepted.push(WolverinePgAcceptedMessage {
                        row_id,
                        envelope: wenv.envelope,
                        metadata: wenv.metadata,
                        staged_job_ids,
                    });
                }
                _ => {
                    delete_ready_row(scope.connection(), &ready_q, row_id).await?;
                    report.controls_handled += 1;
                }
            }
        }

        scope.commit(now).await?;
        Ok(report)
    }

    /// Opens a dedicated PostgreSQL `LISTEN wolverine_queue_wakeup` session.
    /// Multiplexed/transaction-pooled sessions are refused explicitly.
    pub async fn listen_wakeup(
        &self,
        url: &str,
        dedicated_session: bool,
    ) -> Result<WolverinePgWakeup, WolverinePgError> {
        if !dedicated_session {
            return Err(WolverinePgError::Invalid(
                "wolverine_queue_wakeup LISTEN requires a dedicated PostgreSQL session",
            ));
        }
        let options: PgConnectOptions = url
            .parse()
            .map_err(|_| WolverinePgError::Invalid("invalid PostgreSQL LISTEN URL"))?;
        let mut wakeup = WolverinePgWakeup {
            options,
            expected_payload: self.wakeup_payload.clone(),
            listener: None,
        };
        wakeup.connect().await?;
        Ok(wakeup)
    }

    fn qualified_ready(&self) -> Result<String, WolverinePgError> {
        Ok(format!(
            "{}.{}",
            quote_pg_ident(&self.config.transport_schema)?,
            quote_pg_ident(&self.ready_table)?
        ))
    }

    fn qualified_scheduled(&self) -> Result<String, WolverinePgError> {
        Ok(format!(
            "{}.{}",
            quote_pg_ident(&self.config.transport_schema)?,
            quote_pg_ident(&self.scheduled_table)?
        ))
    }

    async fn emit_notify(&self, conn: &mut PgConnection) -> Result<(), WolverinePgError> {
        sqlx::query("SELECT pg_notify($1, $2)")
            .bind(WOLVERINE_PG_WAKEUP_CHANNEL)
            .bind(&self.wakeup_payload)
            .execute(conn)
            .await?;
        Ok(())
    }
}

async fn delete_ready_row(
    conn: &mut PgConnection,
    ready_q: &str,
    row_id: Uuid,
) -> Result<(), WolverinePgError> {
    sqlx::query(&format!("DELETE FROM {ready_q} WHERE id = $1"))
        .bind(row_id)
        .execute(conn)
        .await?;
    Ok(())
}

pub(crate) fn classify_wire_error(err: WolverineError) -> &'static str {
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
