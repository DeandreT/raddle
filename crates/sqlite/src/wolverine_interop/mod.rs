//! Opt-in Wolverine V6.62.0 file-based SQLite WAL SQL-transport and durable-table
//! interoperability adapters (`SQLITE-Q1..Q3`).
//!
//! All types in this module sit behind `feature = "wolverine-interop"` (default
//! disabled) and keep Raddle's `raddle_*` tables (Unix-epoch integer timestamps
//! and JSON envelopes) strictly separated from Wolverine's `{prefix}_wolverine_*`
//! tables (`yyyy-MM-dd HH:mm:ss.fffffff` UTC text timestamps, `julianday()`
//! comparisons, `EnvelopeSerializer` binary `BLOB` bodies, 5-column `_scheduled`
//! tables without `keep_until`, `lower(id)` UUID normalization, and bare
//! unprefixed `wolverine_locks`).
//!
//! File-based SQLite WAL is strictly enforced: `:memory:` and `Mode=Memory` are
//! refused. Zero SQLx migrations are added or modified.

pub mod harness;
pub mod queue;
pub mod tables;

use std::path::Path;
use std::time::Duration;

use chrono::{DateTime, Utc};
use raddle::SubscriptionName;
use raddle_serialization::wolverine::timestamp::{
    TimestampWireFormat, format_timestamp, parse_sqlite_utc_timestamp,
};
use raddle_serialization::wolverine::{SqlUriDialect, WolverineEndpointUri, WolverineError};
use sqlx::SqlitePool;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use uuid::Uuid;

pub use harness::{
    WolverineSqlitePutReading, WolverineSqlitePutReadingAckOnly, WolverineSqlitePutReadingFail,
    WolverineSqliteReadingReceipt, WolverineSqliteWitnessRow, wolverine_sqlite_count_witness,
    wolverine_sqlite_default_binding, wolverine_sqlite_ensure_witness_table,
    wolverine_sqlite_record_witness,
};
pub use queue::{
    WolverineSqliteAcceptedMessage, WolverineSqliteEnqueueReceipt, WolverineSqliteMalformedPolicy,
    WolverineSqlitePollReport, WolverineSqliteQueue, WolverineSqliteRejectedRow,
};
pub use tables::{
    WolverineSqliteIncomingRow, WolverineSqliteStorageSnapshot, WolverineSqliteTables,
};

/// Engine receipt tag for Phase 2 file-based SQLite WAL interop profiles.
pub const WOLVERINE_SQLITE_ENGINE_TAG: &str = "sqlite-wal";

/// Non-MySQL engine receipt tag for `oracle_mysql_credit`.
pub const WOLVERINE_SQLITE_ORACLE_MYSQL_CREDIT: &str = "n/a";

/// Unprefixed Wolverine SQLite lock table name (always bare `wolverine_locks`
/// even when a non-`main` table prefix is configured).
pub const WOLVERINE_SQLITE_LOCKS_TABLE: &str = "wolverine_locks";

/// Exact 5 columns of Wolverine V6.62.0's SQLite `ScheduledMessageTable`
/// (deliberately omits `keep_until`).
pub const WOLVERINE_SQLITE_SCHEDULED_COLUMNS: [&str; 5] =
    ["id", "body", "message_type", "execution_time", "timestamp"];

/// Default Wolverine durability table prefix in Phase 2 SQLite interop runs (`wv_wolverine_*`).
pub const WOLVERINE_SQLITE_DEFAULT_STORAGE_PREFIX: &str = "wv";

/// Default shared Wolverine SQL transport prefix in Phase 2 SQLite interop runs (`wvq_wolverine_queue_*`).
pub const WOLVERINE_SQLITE_DEFAULT_TRANSPORT_PREFIX: &str = "wvq";

/// Default isolated Raddle custody logical namespace in Phase 2 SQLite interop runs.
pub const WOLVERINE_SQLITE_DEFAULT_RADDLE_PREFIX: &str = "raddle";

/// Payload-free failure at the opt-in SQLite Wolverine interop boundary.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum WolverineSqliteError {
    /// Invalid interop configuration, identifier, or prefix isolation boundary.
    #[error("invalid wolverine sqlite interop configuration: {0}")]
    Invalid(&'static str),
    /// In-memory SQLite (`:memory:` or `Mode=Memory`) was requested and refused.
    #[error("wolverine sqlite interop requires a file-based WAL database; in-memory is forbidden")]
    InMemoryForbidden,
    /// Shared Wolverine wire codec or metadata validation failed.
    #[error("wolverine wire boundary failed: {0}")]
    Wire(#[from] WolverineError),
    /// Underlying SQLx SQLite failure (never exposes message payloads).
    #[error("wolverine sqlite database operation failed")]
    Database(#[from] sqlx::Error),
    /// Atomic Raddle SQLite inbox custody staging failed.
    #[error("raddle sqlite custody staging failed")]
    Custody(#[from] crate::Error),
    /// Queue or durability row violated UUID, timestamp, or framing invariants.
    #[error("malformed wolverine sqlite row: {0}")]
    MalformedRow(&'static str),
}

/// Validated configuration binding one Wolverine SQLite WAL transport queue to
/// an isolated Raddle custody boundary.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WolverineSqliteConfig {
    /// Wolverine durability prefix (`main` for bare `wolverine_*`, or e.g. `wv`).
    pub storage_prefix: String,
    /// Shared Wolverine SQL transport prefix (e.g. `wvq`).
    pub transport_prefix: String,
    /// Isolated Raddle custody namespace identifier (distinct from storage/transport).
    pub raddle_prefix: String,
    /// Queue suffix producing `{prefix}_wolverine_queue_<queue_name>`.
    pub queue_name: String,
    /// Whether implicit `rowid` deterministic tie-breaking is enabled (`SQLITE-Q3`).
    pub deterministic_ordering: bool,
    /// Locally trusted Raddle ingress source namespace (never taken from wire headers).
    pub trusted_source: String,
    /// Locally trusted Raddle tenant identity (never overridden by wire `tenant-id`).
    pub trusted_tenant: String,
    /// Locally trusted Raddle subscription destination for staged inbox jobs.
    pub trusted_destination: String,
    /// Default bounded dequeue batch size (`1..=256`).
    pub batch_size: u32,
}

impl WolverineSqliteConfig {
    /// Constructs a baseline configuration using Phase 2 isolated default prefixes.
    pub fn new(
        queue_name: impl Into<String>,
        trusted_source: impl Into<String>,
        trusted_tenant: impl Into<String>,
        trusted_destination: impl Into<String>,
    ) -> Self {
        Self {
            storage_prefix: WOLVERINE_SQLITE_DEFAULT_STORAGE_PREFIX.to_owned(),
            transport_prefix: WOLVERINE_SQLITE_DEFAULT_TRANSPORT_PREFIX.to_owned(),
            raddle_prefix: WOLVERINE_SQLITE_DEFAULT_RADDLE_PREFIX.to_owned(),
            queue_name: queue_name.into(),
            deterministic_ordering: true,
            trusted_source: trusted_source.into(),
            trusted_tenant: trusted_tenant.into(),
            trusted_destination: trusted_destination.into(),
            batch_size: 50,
        }
    }

    /// Overrides the three strictly isolated prefixes (`storage`, `transport`, `raddle`).
    pub fn with_prefixes(
        mut self,
        storage_prefix: impl Into<String>,
        transport_prefix: impl Into<String>,
        raddle_prefix: impl Into<String>,
    ) -> Self {
        self.storage_prefix = storage_prefix.into();
        self.transport_prefix = transport_prefix.into();
        self.raddle_prefix = raddle_prefix.into();
        self
    }

    /// Enables or disables implicit `rowid` tie ordering.
    pub fn with_deterministic_ordering(mut self, enabled: bool) -> Self {
        self.deterministic_ordering = enabled;
        self
    }

    /// Sets the default dequeue batch size (`1..=256`).
    pub fn with_batch_size(mut self, batch_size: u32) -> Self {
        self.batch_size = batch_size;
        self
    }

    /// Validates identifiers, bounds, and hard prefix isolation invariants.
    pub fn validate(&self) -> Result<(), WolverineSqliteError> {
        wolverine_sqlite_validate_identifier(&self.storage_prefix)?;
        wolverine_sqlite_validate_identifier(&self.transport_prefix)?;
        wolverine_sqlite_validate_identifier(&self.raddle_prefix)?;
        wolverine_sqlite_validate_identifier(&self.queue_name)?;

        if self
            .storage_prefix
            .eq_ignore_ascii_case(&self.raddle_prefix)
            || self
                .transport_prefix
                .eq_ignore_ascii_case(&self.raddle_prefix)
            || self
                .storage_prefix
                .eq_ignore_ascii_case(&self.transport_prefix)
        {
            return Err(WolverineSqliteError::Invalid(
                "storage, transport, and raddle prefixes must all be distinct",
            ));
        }

        validate_trusted_token(&self.trusted_source, "trusted source")?;
        validate_trusted_token(&self.trusted_tenant, "trusted tenant")?;
        SubscriptionName::try_new(self.trusted_destination.as_str())
            .map_err(|_| WolverineSqliteError::Invalid("invalid trusted destination"))?;

        if !(1..=256).contains(&self.batch_size) {
            return Err(WolverineSqliteError::Invalid(
                "batch size must be within 1..=256",
            ));
        }
        Ok(())
    }
}

/// Validates a lowercase ASCII SQLite identifier (`[a-z0-9_]`, `1..=64` bytes).
pub fn wolverine_sqlite_validate_identifier(value: &str) -> Result<(), WolverineSqliteError> {
    if value.is_empty()
        || value.len() > 64
        || !value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    {
        return Err(WolverineSqliteError::Invalid(
            "identifier must be 1..=64 lowercase ASCII letters, digits, or underscores",
        ));
    }
    Ok(())
}

/// Enforces Wolverine V6.62.0's file-based SQLite policy
/// (`SqliteConnectionStringPolicy.AssertFileBased`), strictly rejecting empty
/// paths, `:memory:`, `file::memory:`, and `mode=memory` / `Mode=Memory`.
pub fn wolverine_sqlite_assert_file_based(target: &str) -> Result<(), WolverineSqliteError> {
    let trimmed = target.trim();
    if trimmed.is_empty() {
        return Err(WolverineSqliteError::InMemoryForbidden);
    }
    let lower = trimmed.to_ascii_lowercase();
    if lower == ":memory:"
        || lower.starts_with("file::memory:")
        || lower.contains("mode=memory")
        || lower.contains("data source=:memory:")
        || lower.contains("datasource=:memory:")
    {
        return Err(WolverineSqliteError::InMemoryForbidden);
    }
    Ok(())
}

/// Opens a file-based SQLite WAL pool with `synchronous=FULL`, `foreign_keys=ON`,
/// bounded `busy_timeout`, and single-writer serialization (`max_connections=1`),
/// refusing `:memory:` and `Mode=Memory`.
pub async fn wolverine_sqlite_open_file(
    path: impl AsRef<Path>,
    busy_timeout: Duration,
) -> Result<SqlitePool, WolverineSqliteError> {
    let path_ref = path.as_ref();
    let display = path_ref
        .to_str()
        .ok_or(WolverineSqliteError::Invalid("non-UTF-8 sqlite path"))?;
    wolverine_sqlite_assert_file_based(display)?;
    if busy_timeout.is_zero() || busy_timeout > Duration::from_secs(60) {
        return Err(WolverineSqliteError::Invalid(
            "busy_timeout must be within 1ms..=60s",
        ));
    }
    let options = SqliteConnectOptions::new()
        .filename(path_ref)
        .create_if_missing(true)
        .foreign_keys(true)
        .journal_mode(SqliteJournalMode::Wal)
        .synchronous(SqliteSynchronous::Full)
        .busy_timeout(busy_timeout);
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await?;
    Ok(pool)
}

/// Applies Wolverine V6.62.0's `TablePrefixing` rule: `main` or empty returns
/// bare `bare_table`, while any other validated prefix returns
/// `"{prefix}_{bare_table}"`.
///
/// Note: `wolverine_locks` is always bare ([`WOLVERINE_SQLITE_LOCKS_TABLE`])
/// and must never be passed through prefixing.
pub fn wolverine_sqlite_prefixed_table(
    prefix: &str,
    bare_table: &str,
) -> Result<String, WolverineSqliteError> {
    wolverine_sqlite_validate_identifier(bare_table)?;
    if bare_table == WOLVERINE_SQLITE_LOCKS_TABLE {
        return Ok(WOLVERINE_SQLITE_LOCKS_TABLE.to_owned());
    }
    if prefix.is_empty() || prefix.eq_ignore_ascii_case("main") {
        return Ok(bare_table.to_owned());
    }
    wolverine_sqlite_validate_identifier(prefix)?;
    Ok(format!("{prefix}_{bare_table}"))
}

/// Computes Wolverine's ready SQLite queue table name
/// (`{prefix}_wolverine_queue_<name>` or bare `wolverine_queue_<name>` for `main`).
pub fn wolverine_sqlite_queue_table_name(
    transport_prefix: &str,
    queue_name: &str,
) -> Result<String, WolverineSqliteError> {
    wolverine_sqlite_validate_identifier(queue_name)?;
    wolverine_sqlite_prefixed_table(transport_prefix, &format!("wolverine_queue_{queue_name}"))
}

/// Computes Wolverine's 5-column scheduled SQLite queue table name
/// (`{prefix}_wolverine_queue_<name>_scheduled`).
pub fn wolverine_sqlite_scheduled_table_name(
    transport_prefix: &str,
    queue_name: &str,
) -> Result<String, WolverineSqliteError> {
    let ready = wolverine_sqlite_queue_table_name(transport_prefix, queue_name)?;
    Ok(format!("{ready}_scheduled"))
}

/// Formats a [`Uuid`] as lowercase hyphenated text matching `SqliteQueueSender`.
pub fn wolverine_sqlite_format_uuid_queue(id: Uuid) -> String {
    id.hyphenated().to_string()
}

/// Parses a SQLite UUID text column case-insensitively (handling both
/// `SqliteQueueSender`'s lowercase strings and `Microsoft.Data.Sqlite`'s
/// uppercase `Guid` bindings in `wolverine_incoming_envelopes`) and refuses nil
/// or malformed UUIDs.
pub fn wolverine_sqlite_parse_uuid_ci(raw: &str) -> Result<Uuid, WolverineSqliteError> {
    let bytes = raw.as_bytes();
    if bytes.len() != 36
        || bytes[8] != b'-'
        || bytes[13] != b'-'
        || bytes[18] != b'-'
        || bytes[23] != b'-'
    {
        return Err(WolverineSqliteError::MalformedRow("invalid-sqlite-uuid"));
    }
    let parsed = Uuid::parse_str(raw)
        .map_err(|_| WolverineSqliteError::MalformedRow("invalid-sqlite-uuid"))?;
    if parsed.is_nil() {
        return Err(WolverineSqliteError::MalformedRow("nil-sqlite-uuid"));
    }
    Ok(parsed)
}

/// Normalizes a valid non-nil SQLite UUID string to lowercase (`lower(id)` rule).
pub fn wolverine_sqlite_normalize_uuid_lower(raw: &str) -> Result<String, WolverineSqliteError> {
    Ok(wolverine_sqlite_format_uuid_queue(
        wolverine_sqlite_parse_uuid_ci(raw)?,
    ))
}

/// Formats a UTC timestamp in Wolverine's `julianday()`-compatible SQLite format
/// (`yyyy-MM-dd HH:mm:ss.fffffff`).
pub fn wolverine_sqlite_format_utc(dt: DateTime<Utc>) -> String {
    format_timestamp(dt, TimestampWireFormat::SqliteUtcJulianday)
}

/// Parses a Wolverine SQLite UTC text timestamp (`yyyy-MM-dd HH:mm:ss[.fffffff]`
/// or RFC 3339 fallback).
pub fn wolverine_sqlite_parse_utc(raw: &str) -> Result<DateTime<Utc>, WolverineSqliteError> {
    Ok(parse_sqlite_utc_timestamp(raw)?)
}

/// Constructs a canonical `sqlite://<queue>[/<database>]` endpoint URI.
pub fn wolverine_sqlite_queue_uri(
    queue_name: &str,
    database: Option<&str>,
) -> Result<WolverineEndpointUri, WolverineSqliteError> {
    wolverine_sqlite_validate_identifier(queue_name)?;
    let raw = match database {
        Some(db) => {
            wolverine_sqlite_validate_identifier(db)?;
            format!("{}://{queue_name}/{db}", SqlUriDialect::Sqlite.scheme())
        }
        None => format!("{}://{queue_name}", SqlUriDialect::Sqlite.scheme()),
    };
    Ok(WolverineEndpointUri::parse(&raw)?)
}

pub(crate) fn quote_sqlite_ident(ident: &str) -> Result<String, WolverineSqliteError> {
    if ident.is_empty()
        || ident.len() > 128
        || !ident
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    {
        return Err(WolverineSqliteError::Invalid(
            "sqlite table name must contain only lowercase ASCII letters, digits, or underscores",
        ));
    }
    Ok(format!("\"{ident}\""))
}

pub(crate) fn validate_trusted_token(
    value: &str,
    label: &'static str,
) -> Result<(), WolverineSqliteError> {
    if value.trim().is_empty() || value.len() > 128 || value.chars().any(char::is_control) {
        return Err(WolverineSqliteError::Invalid(label));
    }
    Ok(())
}
