//! Shared Phase 2 peer-harness message contracts and witness helpers matching
//! `Phase2.Contracts` and `Phase2.SqlTransports` for file-based SQLite WAL
//! (`SQLITE-Q1..Q3`).

use std::sync::Arc;

use chrono::{DateTime, Utc};
use raddle::wire::WireMessage;
use raddle_serialization::wolverine::{
    ReplyUriAllowlist, ReplyUriPrefix, SqlUriDialect, WolverineAliasRegistry,
    WolverineEndpointBinding, WolverineLimits,
};
use raddle_serialization::{EndpointCodecs, Limits, Registry};
use serde::{Deserialize, Serialize};
use sqlx::SqlitePool;

use super::{
    WolverineSqliteError, quote_sqlite_ident, wolverine_sqlite_format_utc,
    wolverine_sqlite_normalize_uuid_lower, wolverine_sqlite_validate_identifier,
};

/// Canonical Phase 2 request payload (`interop.put-reading.V1`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct WolverineSqlitePutReading {
    /// Sensor identifier (golden vector: `"sensor-7"`).
    pub sensor: String,
    /// Monotonic reading sequence number (golden vector: `42`).
    pub sequence: u32,
    /// Optional UTF-8 note (golden vector: `Some("München 🌐")`).
    pub note: Option<String>,
}

impl WireMessage for WolverineSqlitePutReading {
    const NAME: &'static str = "interop.put-reading";
    const VERSION: u32 = 1;
}

/// Canonical Phase 2 reply payload (`interop.reading-receipt.V1`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct WolverineSqliteReadingReceipt {
    /// Echoed sensor identifier.
    pub sensor: String,
    /// Echoed reading sequence number.
    pub sequence: u32,
    /// Whether the reading was accepted.
    pub accepted: bool,
}

impl WireMessage for WolverineSqliteReadingReceipt {
    const NAME: &'static str = "interop.reading-receipt";
    const VERSION: u32 = 1;
}

/// Canonical Phase 2 ack-only request payload (`interop.put-reading-ack.V1`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct WolverineSqlitePutReadingAckOnly {
    /// Sensor identifier.
    pub sensor: String,
    /// Reading sequence number.
    pub sequence: u32,
    /// Optional UTF-8 note matching `Phase2.Contracts.PutReadingAckOnly`.
    #[serde(default)]
    pub note: Option<String>,
}

impl WireMessage for WolverineSqlitePutReadingAckOnly {
    const NAME: &'static str = "interop.put-reading-ack";
    const VERSION: u32 = 1;
}

/// Canonical Phase 2 permanent-failure test payload (`interop.put-reading-fail.V1`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct WolverineSqlitePutReadingFail {
    /// Sensor identifier.
    pub sensor: String,
    /// Reading sequence number.
    pub sequence: u32,
    /// Failure classifier token echoed into dead-letter diagnostics.
    pub token: String,
}

impl WireMessage for WolverineSqlitePutReadingFail {
    const NAME: &'static str = "interop.put-reading-fail";
    const VERSION: u32 = 1;
}

/// One committed business-effect witness record matching `Phase2.SqlTransports`
/// `{prefix}_interop_witness` (lowercase `envelope_id`, `yyyy-MM-dd HH:mm:ss.fffffff`
/// UTC text `handled_at`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WolverineSqliteWitnessRow {
    /// Envelope UUID string (normalized lowercase on write).
    pub envelope_id: String,
    /// Monotonic effect order observed by the peer handler.
    pub effect_order: i64,
    /// Profile name (`sqlite-q1`, `sqlite-q2`, `sqlite-q3`).
    pub profile: String,
    /// Sensor identifier from `PutReading`.
    pub sensor: String,
    /// Reading sequence number.
    pub sequence: i64,
    /// Optional UTF-8 note.
    pub note: Option<String>,
    /// Handler attempt count.
    pub attempts: i64,
    /// UTC commit timestamp.
    pub handled_at: DateTime<Utc>,
}

/// Builds the default Phase 2 SQLite [`WolverineEndpointBinding`] registering
/// all four `Phase2.Contracts` `*.V1` aliases and an optional deny-by-default
/// `sqlite://` reply-URI prefix allowlist.
pub fn wolverine_sqlite_default_binding(
    reply_queue_prefix: Option<&str>,
) -> Result<Arc<WolverineEndpointBinding>, WolverineSqliteError> {
    let mut registry = Registry::default();
    registry
        .json::<WolverineSqlitePutReading>()
        .map_err(|_| WolverineSqliteError::Invalid("failed to register PutReading JSON codec"))?;
    registry
        .json::<WolverineSqliteReadingReceipt>()
        .map_err(|_| {
            WolverineSqliteError::Invalid("failed to register ReadingReceipt JSON codec")
        })?;
    registry
        .json::<WolverineSqlitePutReadingAckOnly>()
        .map_err(|_| {
            WolverineSqliteError::Invalid("failed to register PutReadingAckOnly JSON codec")
        })?;
    registry
        .json::<WolverineSqlitePutReadingFail>()
        .map_err(|_| {
            WolverineSqliteError::Invalid("failed to register PutReadingFail JSON codec")
        })?;
    let codecs = Arc::new(
        EndpointCodecs::new(Arc::new(registry), Limits::default())
            .map_err(|_| WolverineSqliteError::Invalid("failed to construct EndpointCodecs"))?,
    );

    let mut aliases = WolverineAliasRegistry::default();
    aliases.register_identity::<WolverineSqlitePutReading>("interop.put-reading", 1)?;
    aliases.register_identity::<WolverineSqliteReadingReceipt>("interop.reading-receipt", 1)?;
    aliases.register_identity::<WolverineSqlitePutReadingAckOnly>("interop.put-reading-ack", 1)?;
    aliases.register_identity::<WolverineSqlitePutReadingFail>("interop.put-reading-fail", 1)?;

    let mut allowlist = ReplyUriAllowlist::new();
    if let Some(prefix) = reply_queue_prefix {
        allowlist.allow_prefix(ReplyUriPrefix::SqlQueue {
            dialect: SqlUriDialect::Sqlite,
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

/// Ensures the isolated `{prefix}_interop_witness` table exists inside
/// `BEGIN IMMEDIATE`.
pub async fn wolverine_sqlite_ensure_witness_table(
    pool: &SqlitePool,
    prefix: &str,
) -> Result<(), WolverineSqliteError> {
    wolverine_sqlite_validate_identifier(prefix)?;
    let table_q = quote_sqlite_ident(&format!("{prefix}_interop_witness"))?;
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await?;
    sqlx::query(&format!(
        "CREATE TABLE IF NOT EXISTS {table_q} (
            envelope_id TEXT PRIMARY KEY,
            effect_order INTEGER NOT NULL,
            profile TEXT NOT NULL,
            sensor TEXT NOT NULL,
            sequence INTEGER NOT NULL,
            note TEXT NULL,
            attempts INTEGER NOT NULL,
            handled_at TEXT NOT NULL
        )"
    ))
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

/// Records one idempotent witness row (`INSERT OR IGNORE`) inside
/// `BEGIN IMMEDIATE`, normalizing `envelope_id` to lowercase and formatting
/// `handled_at` as `yyyy-MM-dd HH:mm:ss.fffffff`.
pub async fn wolverine_sqlite_record_witness(
    pool: &SqlitePool,
    prefix: &str,
    row: &WolverineSqliteWitnessRow,
) -> Result<bool, WolverineSqliteError> {
    wolverine_sqlite_validate_identifier(prefix)?;
    let normalized_id = wolverine_sqlite_normalize_uuid_lower(&row.envelope_id)?;
    let handled_text = wolverine_sqlite_format_utc(row.handled_at);
    let table_q = quote_sqlite_ident(&format!("{prefix}_interop_witness"))?;
    let mut tx = pool.begin_with("BEGIN IMMEDIATE").await?;
    let res = sqlx::query(&format!(
        "INSERT OR IGNORE INTO {table_q}
            (envelope_id, effect_order, profile, sensor, sequence, note, attempts, handled_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
    ))
    .bind(normalized_id)
    .bind(row.effect_order)
    .bind(&row.profile)
    .bind(&row.sensor)
    .bind(row.sequence)
    .bind(&row.note)
    .bind(row.attempts)
    .bind(handled_text)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(res.rows_affected() > 0)
}

/// Counts committed rows in `{prefix}_interop_witness`.
pub async fn wolverine_sqlite_count_witness(
    pool: &SqlitePool,
    prefix: &str,
) -> Result<i64, WolverineSqliteError> {
    wolverine_sqlite_validate_identifier(prefix)?;
    let table_q = quote_sqlite_ident(&format!("{prefix}_interop_witness"))?;
    let count: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {table_q}"))
        .fetch_one(pool)
        .await?;
    Ok(count)
}
