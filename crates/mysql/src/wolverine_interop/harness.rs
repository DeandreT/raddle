//! Shared Phase 2 peer-harness message contracts and witness helpers matching
//! `Phase2.Contracts` and `Phase2.SqlTransports` for MariaDB 13.1.2
//! (`MDB-Q1..Q3`, `engine=mariadb-13.1.2`, `oracle_mysql_credit=none`).

use std::sync::Arc;

use chrono::{DateTime, Utc};
use raddle::wire::WireMessage;
use raddle_serialization::wolverine::{
    ReplyUriAllowlist, ReplyUriPrefix, SqlUriDialect, WolverineAliasRegistry,
    WolverineEndpointBinding, WolverineLimits,
};
use raddle_serialization::{EndpointCodecs, Limits, Registry};
use serde::{Deserialize, Serialize};
use sqlx::{MySqlConnection, MySqlPool};

use super::{WolverineMySqlError, quote_mysql_ident, wolverine_mysql_datetime6_utc};

/// Canonical Phase 2 request payload (`interop.put-reading.V1`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct WolverineMySqlPutReading {
    /// Sensor identifier (golden vector: `"sensor-7"`).
    pub sensor: String,
    /// Monotonic reading sequence number (golden vector: `42`).
    pub sequence: u32,
    /// Optional UTF-8 note (golden vector: `Some("München 🌐")`).
    pub note: Option<String>,
}

impl WireMessage for WolverineMySqlPutReading {
    const NAME: &'static str = "interop.put-reading";
    const VERSION: u32 = 1;
}

/// Canonical Phase 2 reply payload (`interop.reading-receipt.V1`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct WolverineMySqlReadingReceipt {
    /// Echoed sensor identifier.
    pub sensor: String,
    /// Echoed reading sequence number.
    pub sequence: u32,
    /// Whether the reading was accepted.
    pub accepted: bool,
}

impl WireMessage for WolverineMySqlReadingReceipt {
    const NAME: &'static str = "interop.reading-receipt";
    const VERSION: u32 = 1;
}

/// Canonical Phase 2 ack-only request payload (`interop.put-reading-ack.V1`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct WolverineMySqlPutReadingAckOnly {
    /// Sensor identifier.
    pub sensor: String,
    /// Reading sequence number.
    pub sequence: u32,
    /// Optional UTF-8 note matching `Phase2.Contracts.PutReadingAckOnly`.
    #[serde(default)]
    pub note: Option<String>,
}

impl WireMessage for WolverineMySqlPutReadingAckOnly {
    const NAME: &'static str = "interop.put-reading-ack";
    const VERSION: u32 = 1;
}

/// Canonical Phase 2 permanent-failure test payload (`interop.put-reading-fail.V1`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct WolverineMySqlPutReadingFail {
    /// Sensor identifier.
    pub sensor: String,
    /// Reading sequence number.
    pub sequence: u32,
    /// Failure classifier token echoed into dead-letter diagnostics.
    pub token: String,
}

impl WireMessage for WolverineMySqlPutReadingFail {
    const NAME: &'static str = "interop.put-reading-fail";
    const VERSION: u32 = 1;
}

/// One committed business-effect witness record matching `Phase2.SqlTransports`
/// MariaDB `interop_witness` (`CHAR(36)` PK, `DATETIME(6)` UTC).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WolverineMySqlWitnessRow {
    /// Lowercase hyphenated `CHAR(36)` envelope identity.
    pub envelope_id: String,
    /// Monotonic effect order observed by the peer handler.
    pub effect_order: i32,
    /// Profile name (`mdb-q1`, `mdb-q2`, `mdb-q3`).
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

/// Builds the default Phase 2 MariaDB [`WolverineEndpointBinding`] registering
/// all four `Phase2.Contracts` `*.V1` aliases and an optional deny-by-default
/// `mysql://` reply-URI prefix allowlist.
pub fn wolverine_mysql_default_binding(
    reply_queue_prefix: Option<&str>,
) -> Result<Arc<WolverineEndpointBinding>, WolverineMySqlError> {
    let mut registry = Registry::default();
    registry
        .json::<WolverineMySqlPutReading>()
        .map_err(|_| WolverineMySqlError::Invalid("failed to register PutReading JSON codec"))?;
    registry
        .json::<WolverineMySqlReadingReceipt>()
        .map_err(|_| {
            WolverineMySqlError::Invalid("failed to register ReadingReceipt JSON codec")
        })?;
    registry
        .json::<WolverineMySqlPutReadingAckOnly>()
        .map_err(|_| {
            WolverineMySqlError::Invalid("failed to register PutReadingAckOnly JSON codec")
        })?;
    registry
        .json::<WolverineMySqlPutReadingFail>()
        .map_err(|_| {
            WolverineMySqlError::Invalid("failed to register PutReadingFail JSON codec")
        })?;
    let codecs = Arc::new(
        EndpointCodecs::new(Arc::new(registry), Limits::default())
            .map_err(|_| WolverineMySqlError::Invalid("failed to construct EndpointCodecs"))?,
    );

    let mut aliases = WolverineAliasRegistry::default();
    aliases.register_identity::<WolverineMySqlPutReading>("interop.put-reading", 1)?;
    aliases.register_identity::<WolverineMySqlReadingReceipt>("interop.reading-receipt", 1)?;
    aliases.register_identity::<WolverineMySqlPutReadingAckOnly>("interop.put-reading-ack", 1)?;
    aliases.register_identity::<WolverineMySqlPutReadingFail>("interop.put-reading-fail", 1)?;

    let mut allowlist = ReplyUriAllowlist::new();
    if let Some(prefix) = reply_queue_prefix {
        allowlist.allow_prefix(ReplyUriPrefix::SqlQueue {
            dialect: SqlUriDialect::Mysql,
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

/// Ensures the isolated `interop_witness` table exists inside `database`.
pub async fn wolverine_mysql_ensure_witness_table(
    pool: &MySqlPool,
    database: &str,
) -> Result<(), WolverineMySqlError> {
    let db_q = quote_mysql_ident(database)?;
    sqlx::query(&format!("CREATE DATABASE IF NOT EXISTS {db_q}"))
        .execute(pool)
        .await?;
    sqlx::query(&format!(
        "CREATE TABLE IF NOT EXISTS {db_q}.`interop_witness` (
            envelope_id CHAR(36) PRIMARY KEY,
            effect_order INT NOT NULL,
            profile VARCHAR(64) NOT NULL,
            sensor VARCHAR(255) NOT NULL,
            sequence BIGINT NOT NULL,
            note TEXT NULL,
            attempts INT NOT NULL,
            handled_at DATETIME(6) NOT NULL
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"
    ))
    .execute(pool)
    .await?;
    Ok(())
}

/// Records one idempotent witness row on an active InnoDB connection so it
/// commits or rolls back atomically with queue settlement (`MDB-Q2`).
pub async fn wolverine_mysql_record_witness(
    conn: &mut MySqlConnection,
    database: &str,
    row: &WolverineMySqlWitnessRow,
) -> Result<bool, WolverineMySqlError> {
    let db_q = quote_mysql_ident(database)?;
    let handled_dt = wolverine_mysql_datetime6_utc(row.handled_at)?;
    let res = sqlx::query(&format!(
        "INSERT INTO {db_q}.`interop_witness`
            (envelope_id, effect_order, profile, sensor, sequence, note, attempts, handled_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)
         ON DUPLICATE KEY UPDATE envelope_id = envelope_id"
    ))
    .bind(&row.envelope_id)
    .bind(row.effect_order)
    .bind(&row.profile)
    .bind(&row.sensor)
    .bind(row.sequence)
    .bind(&row.note)
    .bind(row.attempts)
    .bind(handled_dt)
    .execute(conn)
    .await?;
    Ok(res.rows_affected() == 1)
}

/// Counts committed rows in `{database}.interop_witness`.
pub async fn wolverine_mysql_count_witness(
    pool: &MySqlPool,
    database: &str,
) -> Result<i64, WolverineMySqlError> {
    let db_q = quote_mysql_ident(database)?;
    let count: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {db_q}.`interop_witness`"))
        .fetch_one(pool)
        .await?;
    Ok(count)
}
