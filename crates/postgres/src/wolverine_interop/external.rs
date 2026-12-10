//! Bidirectional PostgreSQL neutral `ExternalMessageTable` adapter (`PG-EXT1`).
//!
//! Interoperates with Wolverine V6.62.0's `ExternalMessageTable` (`id uuid PK`,
//! `json_body jsonb`, `timestamp timestamptz`, `message_type text`), kept
//! strictly separate from `wolverine_queue_*` transport rows and `raddle_*`
//! custody tables.

use chrono::{DateTime, Utc};
use raddle::SubscriptionName;
use raddle::wire::WireMessage;
use raddle_serialization::wolverine::{
    WolverineDecoded, WolverineEndpointBinding, WolverineMetadata,
};
use serde::Serialize;
use sqlx::PgPool;
use uuid::Uuid;

use crate::{Delivery, DeliveryKind, Store};

use super::queue::{
    WolverinePgAcceptedMessage, WolverinePgMalformedPolicy, WolverinePgRejectedRow,
    classify_wire_error,
};
use super::{
    WOLVERINE_PG_ENGINE_TAG, WOLVERINE_PG_ORACLE_MYSQL_CREDIT, WolverinePgError, quote_pg_ident,
    validate_trusted_token, wolverine_pg_validate_identifier,
};

/// Configuration for one neutral PostgreSQL `ExternalMessageTable` (`PG-EXT1`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WolverinePgExternalConfig {
    /// External table schema (e.g. `ext_interop`).
    pub schema: String,
    /// External table name (e.g. `readings_in`).
    pub table: String,
    /// UUID primary key column (default `id`).
    pub id_column: String,
    /// JSONB payload column (default `json_body`).
    pub json_body_column: String,
    /// UTC timestamp column (default `timestamp`).
    pub timestamp_column: String,
    /// Optional wire `message_type` text column (default `message_type`).
    pub message_type_column: String,
    /// Optional fallback wire alias when `message_type` column is `NULL` or empty.
    pub default_message_type: Option<String>,
    /// Locally trusted Raddle ingress source namespace.
    pub trusted_source: String,
    /// Locally trusted Raddle tenant identity.
    pub trusted_tenant: String,
    /// Locally trusted Raddle local inbox destination.
    pub trusted_destination: String,
}

impl WolverinePgExternalConfig {
    /// Constructs a configuration matching `Phase2.SqlTransports` `PG-EXT1` defaults.
    pub fn new(
        schema: impl Into<String>,
        table: impl Into<String>,
        trusted_source: impl Into<String>,
        trusted_tenant: impl Into<String>,
        trusted_destination: impl Into<String>,
    ) -> Self {
        Self {
            schema: schema.into(),
            table: table.into(),
            id_column: "id".to_owned(),
            json_body_column: "json_body".to_owned(),
            timestamp_column: "timestamp".to_owned(),
            message_type_column: "message_type".to_owned(),
            default_message_type: None,
            trusted_source: trusted_source.into(),
            trusted_tenant: trusted_tenant.into(),
            trusted_destination: trusted_destination.into(),
        }
    }

    /// Sets an explicit fallback wire `message_type` alias when a row's column is null/empty.
    pub fn with_default_message_type(mut self, alias: impl Into<String>) -> Self {
        self.default_message_type = Some(alias.into());
        self
    }

    /// Validates all SQL identifiers and trusted origin fields.
    pub fn validate(&self) -> Result<(), WolverinePgError> {
        for ident in [
            self.schema.as_str(),
            self.table.as_str(),
            self.id_column.as_str(),
            self.json_body_column.as_str(),
            self.timestamp_column.as_str(),
            self.message_type_column.as_str(),
        ] {
            wolverine_pg_validate_identifier(ident)?;
        }
        let mut cols = [
            self.id_column.as_str(),
            self.json_body_column.as_str(),
            self.timestamp_column.as_str(),
            self.message_type_column.as_str(),
        ];
        cols.sort_unstable();
        if cols.windows(2).any(|w| w[0] == w[1]) {
            return Err(WolverinePgError::Invalid(
                "external table column names must be distinct",
            ));
        }
        validate_trusted_token(&self.trusted_source, "trusted source")?;
        validate_trusted_token(&self.trusted_tenant, "trusted tenant")?;
        SubscriptionName::try_new(self.trusted_destination.as_str())
            .map_err(|_| WolverinePgError::Invalid("invalid trusted destination"))?;
        Ok(())
    }
}

/// Summary returned by one `PG-EXT1` external-table poll sweep (`W→R`).
#[derive(Clone, Debug)]
pub struct WolverinePgExternalPollReport {
    /// Engine receipt tag (`postgresql-18.7`).
    pub engine: &'static str,
    /// Non-MySQL `oracle_mysql_credit` tag (`n/a`).
    pub oracle_mysql_credit: &'static str,
    /// Total rows examined during this sweep.
    pub scanned: usize,
    /// Valid JSON messages decoded and atomically staged into Raddle custody.
    pub accepted: Vec<WolverinePgAcceptedMessage>,
    /// Malformed or unregistered rows rejected without stalling healthy siblings.
    pub rejected: Vec<WolverinePgRejectedRow>,
}

/// Bidirectional adapter for one PostgreSQL neutral `ExternalMessageTable` (`PG-EXT1`).
#[derive(Clone)]
pub struct WolverinePgExternalTable {
    config: WolverinePgExternalConfig,
}

impl WolverinePgExternalTable {
    /// Validates and constructs an external-table interop adapter.
    pub fn new(config: WolverinePgExternalConfig) -> Result<Self, WolverinePgError> {
        config.validate()?;
        Ok(Self { config })
    }

    /// Borrows the validated external-table configuration.
    pub fn config(&self) -> &WolverinePgExternalConfig {
        &self.config
    }

    /// Explicitly provisions the neutral external JSON table matching Wolverine's
    /// `ExternalMessageTable` DDL (`PG-EXT1`).
    pub async fn provision_table(&self, pool: &PgPool) -> Result<(), WolverinePgError> {
        let schema_q = quote_pg_ident(&self.config.schema)?;
        let table_q = self.qualified_table()?;
        let id_q = quote_pg_ident(&self.config.id_column)?;
        let body_q = quote_pg_ident(&self.config.json_body_column)?;
        let ts_q = quote_pg_ident(&self.config.timestamp_column)?;
        let type_q = quote_pg_ident(&self.config.message_type_column)?;

        let mut tx = pool.begin().await?;
        sqlx::query(&format!("CREATE SCHEMA IF NOT EXISTS {schema_q}"))
            .execute(&mut *tx)
            .await?;
        sqlx::query(&format!(
            "CREATE TABLE IF NOT EXISTS {table_q} (
                {id_q} uuid PRIMARY KEY,
                {body_q} jsonb NOT NULL,
                {ts_q} timestamptz DEFAULT now(),
                {type_q} text NULL
            )"
        ))
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Inserts one typed JSON message into the neutral external table for
    /// Wolverine's `ExternalMessageTableListener` (`R→W` `PG-EXT1`).
    pub async fn insert_message<M: WireMessage + Serialize>(
        &self,
        pool: &PgPool,
        id: Uuid,
        wolverine_message_type: &str,
        payload: &M,
    ) -> Result<bool, WolverinePgError> {
        if id.is_nil() || wolverine_message_type.is_empty() || wolverine_message_type.len() > 512 {
            return Err(WolverinePgError::Invalid(
                "external message requires non-nil id and bounded message_type",
            ));
        }
        let raw_json = serde_json::to_string(payload)
            .map_err(|_| WolverinePgError::Invalid("failed to encode JSON payload"))?;
        self.insert_raw_json_for_negative_control(pool, id, Some(wolverine_message_type), &raw_json)
            .await
    }

    /// Inserts a raw JSONB document (used for both typed sends and malformed /
    /// wrong-schema `PG-EXT1` negative controls).
    pub async fn insert_raw_json_for_negative_control(
        &self,
        pool: &PgPool,
        id: Uuid,
        wolverine_message_type: Option<&str>,
        raw_json: &str,
    ) -> Result<bool, WolverinePgError> {
        if id.is_nil() {
            return Err(WolverinePgError::Invalid("external row id cannot be nil"));
        }
        let table_q = self.qualified_table()?;
        let id_q = quote_pg_ident(&self.config.id_column)?;
        let body_q = quote_pg_ident(&self.config.json_body_column)?;
        let ts_q = quote_pg_ident(&self.config.timestamp_column)?;
        let type_q = quote_pg_ident(&self.config.message_type_column)?;

        let res = sqlx::query(&format!(
            "INSERT INTO {table_q} ({id_q}, {body_q}, {ts_q}, {type_q})
             VALUES ($1, $2::jsonb, now(), $3)
             ON CONFLICT ({id_q}) DO NOTHING"
        ))
        .bind(id)
        .bind(raw_json)
        .bind(wolverine_message_type)
        .execute(pool)
        .await?;
        Ok(res.rows_affected() > 0)
    }

    /// Polls neutral `json_body` rows (`FOR UPDATE SKIP LOCKED`), decodes via
    /// `binding`, stages valid messages atomically into Raddle custody, and
    /// rejects malformed/unregistered rows without halting healthy siblings (`W→R`).
    pub async fn poll_into_raddle_inbox(
        &self,
        store: &Store,
        binding: &WolverineEndpointBinding,
        now: DateTime<Utc>,
        limit: u32,
        malformed_policy: WolverinePgMalformedPolicy,
    ) -> Result<WolverinePgExternalPollReport, WolverinePgError> {
        if !(1..=256).contains(&limit) {
            return Err(WolverinePgError::Invalid(
                "external poll limit must be within 1..=256",
            ));
        }
        let table_q = self.qualified_table()?;
        let id_q = quote_pg_ident(&self.config.id_column)?;
        let body_q = quote_pg_ident(&self.config.json_body_column)?;
        let ts_q = quote_pg_ident(&self.config.timestamp_column)?;
        let type_q = quote_pg_ident(&self.config.message_type_column)?;

        type RawExternalRow = (Uuid, String, Option<DateTime<Utc>>, Option<String>);
        let mut scope = store.begin().await?;
        let rows: Vec<RawExternalRow> = sqlx::query_as(&format!(
            "SELECT {id_q}, {body_q}::text, {ts_q}, {type_q}
                 FROM {table_q}
                 ORDER BY {ts_q} NULLS LAST, {id_q}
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
        let mut report = WolverinePgExternalPollReport {
            engine: WOLVERINE_PG_ENGINE_TAG,
            oracle_mysql_credit: WOLVERINE_PG_ORACLE_MYSQL_CREDIT,
            scanned: rows.len(),
            accepted: Vec::new(),
            rejected: Vec::new(),
        };

        for (row_id, json_text, timestamp, message_type_col) in rows {
            let resolved_type = message_type_col
                .filter(|s| !s.trim().is_empty())
                .or_else(|| self.config.default_message_type.clone());
            let label = resolved_type.clone().unwrap_or_default();
            let meta = WolverineMetadata {
                id: Some(row_id),
                message_type: resolved_type,
                content_type: Some("application/json".to_owned()),
                sent_at: Some(timestamp.unwrap_or(now)),
                ..WolverineMetadata::default()
            };

            let decoded = binding.decode_wire_parts(
                meta,
                Some("application/json"),
                json_text.as_bytes(),
                Some(row_id),
                Some(timestamp.unwrap_or(now)),
            );

            match decoded {
                Ok(WolverineDecoded::Message(wenv)) => {
                    let staged_job_ids = scope
                        .stage_received(
                            &self.config.trusted_source,
                            &self.config.trusted_tenant,
                            &wenv.envelope,
                            std::slice::from_ref(&delivery),
                        )
                        .await?;
                    sqlx::query(&format!("DELETE FROM {table_q} WHERE {id_q} = $1"))
                        .bind(row_id)
                        .execute(scope.connection())
                        .await?;
                    report.accepted.push(WolverinePgAcceptedMessage {
                        row_id,
                        envelope: wenv.envelope,
                        metadata: wenv.metadata,
                        staged_job_ids,
                    });
                }
                Ok(_) => {
                    sqlx::query(&format!("DELETE FROM {table_q} WHERE {id_q} = $1"))
                        .bind(row_id)
                        .execute(scope.connection())
                        .await?;
                    report.rejected.push(WolverinePgRejectedRow {
                        row_id,
                        message_type: label,
                        reason: "unexpected-control-in-external-table",
                    });
                }
                Err(wire_err) => match malformed_policy {
                    WolverinePgMalformedPolicy::DiscardAndRecord => {
                        sqlx::query(&format!("DELETE FROM {table_q} WHERE {id_q} = $1"))
                            .bind(row_id)
                            .execute(scope.connection())
                            .await?;
                        report.rejected.push(WolverinePgRejectedRow {
                            row_id,
                            message_type: label,
                            reason: classify_wire_error(wire_err),
                        });
                    }
                    WolverinePgMalformedPolicy::RollbackBatch => {
                        scope.mark_rollback_only();
                        return Err(WolverinePgError::Wire(wire_err));
                    }
                },
            }
        }

        scope.commit(now).await?;
        Ok(report)
    }

    fn qualified_table(&self) -> Result<String, WolverinePgError> {
        Ok(format!(
            "{}.{}",
            quote_pg_ident(&self.config.schema)?,
            quote_pg_ident(&self.config.table)?
        ))
    }
}
