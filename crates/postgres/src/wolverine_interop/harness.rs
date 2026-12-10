//! Shared Phase 2 peer-harness message contracts and witness helpers matching
//! `Phase2.Contracts` and `Phase2.SqlTransports` for PostgreSQL 18.7 (`PG-Q1..Q4`,
//! `PG-EXT1`).

use std::sync::Arc;

use chrono::{DateTime, Utc};
use raddle::wire::WireMessage;
use raddle_serialization::wolverine::{
    ReplyUriAllowlist, ReplyUriPrefix, SqlUriDialect, WolverineAliasRegistry,
    WolverineEndpointBinding, WolverineLimits,
};
use raddle_serialization::{EndpointCodecs, Limits, Registry};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

use super::{WolverinePgError, quote_pg_ident};

/// Canonical Phase 2 request payload (`interop.put-reading.V1`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct WolverinePgPutReading {
    /// Sensor identifier (golden vector: `"sensor-7"`).
    pub sensor: String,
    /// Monotonic reading sequence number (golden vector: `42`).
    pub sequence: u32,
    /// Optional UTF-8 note (golden vector: `Some("München 🌐")`).
    pub note: Option<String>,
}

impl WireMessage for WolverinePgPutReading {
    const NAME: &'static str = "interop.put-reading";
    const VERSION: u32 = 1;
}

/// Canonical Phase 2 reply payload (`interop.reading-receipt.V1`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct WolverinePgReadingReceipt {
    /// Echoed sensor identifier.
    pub sensor: String,
    /// Echoed reading sequence number.
    pub sequence: u32,
    /// Whether the reading was accepted.
    pub accepted: bool,
}

impl WireMessage for WolverinePgReadingReceipt {
    const NAME: &'static str = "interop.reading-receipt";
    const VERSION: u32 = 1;
}

/// Canonical Phase 2 ack-only request payload (`interop.put-reading-ack.V1`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct WolverinePgPutReadingAckOnly {
    /// Sensor identifier.
    pub sensor: String,
    /// Reading sequence number.
    pub sequence: u32,
    /// Optional UTF-8 note matching `Phase2.Contracts.PutReadingAckOnly`.
    #[serde(default)]
    pub note: Option<String>,
}

impl WireMessage for WolverinePgPutReadingAckOnly {
    const NAME: &'static str = "interop.put-reading-ack";
    const VERSION: u32 = 1;
}

/// Canonical Phase 2 permanent-failure test payload (`interop.put-reading-fail.V1`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct WolverinePgPutReadingFail {
    /// Sensor identifier.
    pub sensor: String,
    /// Reading sequence number.
    pub sequence: u32,
    /// Failure classifier token echoed into dead-letter diagnostics.
    pub token: String,
}

impl WireMessage for WolverinePgPutReadingFail {
    const NAME: &'static str = "interop.put-reading-fail";
    const VERSION: u32 = 1;
}

/// One committed business-effect witness record matching `Phase2.SqlTransports`
/// `interop_witness`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WolverinePgWitnessRow {
    /// Lowercase hyphenated envelope identity.
    pub envelope_id: String,
    /// Monotonic effect order observed by the peer handler.
    pub effect_order: i32,
    /// Profile name (`pg-q1`, `pg-q2`, `pg-q3`, `pg-q4`, `pg-ext1`).
    pub profile: String,
    /// Sensor identifier from `PutReading`.
    pub sensor: String,
    /// Reading sequence number.
    pub sequence: i64,
    /// Optional UTF-8 note.
    pub note: Option<String>,
    /// Handler attempt count.
    pub attempts: i32,
    /// UTC commit timestamp.
    pub handled_at: DateTime<Utc>,
}

/// Builds the default Phase 2 PostgreSQL [`WolverineEndpointBinding`] registering
/// all four `Phase2.Contracts` `*.V1` aliases and an optional deny-by-default
/// `postgresql://` reply-URI prefix allowlist.
pub fn wolverine_pg_default_binding(
    reply_queue_prefix: Option<&str>,
) -> Result<Arc<WolverineEndpointBinding>, WolverinePgError> {
    let mut registry = Registry::default();
    registry
        .json::<WolverinePgPutReading>()
        .map_err(|_| WolverinePgError::Invalid("failed to register PutReading JSON codec"))?;
    registry
        .json::<WolverinePgReadingReceipt>()
        .map_err(|_| WolverinePgError::Invalid("failed to register ReadingReceipt JSON codec"))?;
    registry
        .json::<WolverinePgPutReadingAckOnly>()
        .map_err(|_| {
            WolverinePgError::Invalid("failed to register PutReadingAckOnly JSON codec")
        })?;
    registry
        .json::<WolverinePgPutReadingFail>()
        .map_err(|_| WolverinePgError::Invalid("failed to register PutReadingFail JSON codec"))?;
    let codecs = Arc::new(
        EndpointCodecs::new(Arc::new(registry), Limits::default())
            .map_err(|_| WolverinePgError::Invalid("failed to construct EndpointCodecs"))?,
    );

    let mut aliases = WolverineAliasRegistry::default();
    aliases.register_identity::<WolverinePgPutReading>("interop.put-reading", 1)?;
    aliases.register_identity::<WolverinePgReadingReceipt>("interop.reading-receipt", 1)?;
    aliases.register_identity::<WolverinePgPutReadingAckOnly>("interop.put-reading-ack", 1)?;
    aliases.register_identity::<WolverinePgPutReadingFail>("interop.put-reading-fail", 1)?;

    let mut allowlist = ReplyUriAllowlist::new();
    if let Some(prefix) = reply_queue_prefix {
        allowlist.allow_prefix(ReplyUriPrefix::SqlQueue {
            dialect: SqlUriDialect::Postgresql,
            database: None,
            queue_prefix: prefix.to_owned(),
        })?;
    }

    let binding = WolverineEndpointBinding::new(
        Arc::new(aliases),
        codecs,
        WolverineLimits::default(),
        Arc::new(allowlist),
    )?;
    Ok(Arc::new(binding))
}

/// Ensures the isolated `interop_witness` table exists inside `schema`.
pub async fn wolverine_pg_ensure_witness_table(
    pool: &PgPool,
    schema: &str,
) -> Result<(), WolverinePgError> {
    let schema_q = quote_pg_ident(schema)?;
    let mut tx = pool.begin().await?;
    sqlx::query(&format!("CREATE SCHEMA IF NOT EXISTS {schema_q}"))
        .execute(&mut *tx)
        .await?;
    sqlx::query(&format!(
        "CREATE TABLE IF NOT EXISTS {schema_q}.\"interop_witness\" (
            envelope_id text PRIMARY KEY,
            effect_order integer NOT NULL,
            profile text NOT NULL,
            sensor text NOT NULL,
            sequence bigint NOT NULL,
            note text NULL,
            attempts integer NOT NULL,
            handled_at timestamptz NOT NULL
        )"
    ))
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

/// Records one idempotent witness row (`ON CONFLICT (envelope_id) DO NOTHING`).
pub async fn wolverine_pg_record_witness(
    pool: &PgPool,
    schema: &str,
    row: &WolverinePgWitnessRow,
) -> Result<bool, WolverinePgError> {
    let schema_q = quote_pg_ident(schema)?;
    let res = sqlx::query(&format!(
        "INSERT INTO {schema_q}.\"interop_witness\"
            (envelope_id, effect_order, profile, sensor, sequence, note, attempts, handled_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
         ON CONFLICT (envelope_id) DO NOTHING"
    ))
    .bind(&row.envelope_id)
    .bind(row.effect_order)
    .bind(&row.profile)
    .bind(&row.sensor)
    .bind(row.sequence)
    .bind(&row.note)
    .bind(row.attempts)
    .bind(row.handled_at)
    .execute(pool)
    .await?;
    Ok(res.rows_affected() > 0)
}

/// Counts committed rows in `{schema}.interop_witness`.
pub async fn wolverine_pg_count_witness(
    pool: &PgPool,
    schema: &str,
) -> Result<i64, WolverinePgError> {
    let schema_q = quote_pg_ident(schema)?;
    let count: i64 = sqlx::query_scalar(&format!(
        "SELECT COUNT(*) FROM {schema_q}.\"interop_witness\""
    ))
    .fetch_one(pool)
    .await?;
    Ok(count)
}
