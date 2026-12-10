//! Opt-in Wolverine V6.62.0 MariaDB 13.1.2 / MySQL-protocol SQL-transport and
//! durable-table interoperability adapters (`MDB-Q1..Q3`).
//!
//! All types in this module sit behind `feature = "wolverine-interop"` (default
//! disabled) and keep Raddle's `raddle_mysql_*` tables (`BINARY(16)` keys in
//! `raddle_app`) strictly separate from Wolverine's `wolverine_*` and
//! `wolverine_queue_*` tables (`CHAR(36)` keys and `LONGBLOB` binary bodies in
//! `wolverine_app` / `wolverine_queues`).
//!
//! Zero SQLx migrations are added or modified, and held F20 branches (`#392`
//! session lock, `#393` tenant database) remain untouched. Every live receipt
//! targets disposable MariaDB 13.1.2 (`engine=mariadb-13.1.2`,
//! `oracle_mysql_credit=none`).

pub mod harness;
pub mod queue;
pub mod tables;

use chrono::{DateTime, Datelike, NaiveDateTime, TimeDelta, Utc};
use raddle::SubscriptionName;
use raddle_serialization::wolverine::{SqlUriDialect, WolverineEndpointUri, WolverineError};
use uuid::Uuid;

pub use harness::{
    WolverineMySqlPutReading, WolverineMySqlPutReadingAckOnly, WolverineMySqlPutReadingFail,
    WolverineMySqlReadingReceipt, WolverineMySqlWitnessRow, wolverine_mysql_count_witness,
    wolverine_mysql_default_binding, wolverine_mysql_ensure_witness_table,
    wolverine_mysql_record_witness,
};
pub use queue::{
    WolverineMySqlAcceptedMessage, WolverineMySqlEnqueueReceipt, WolverineMySqlHandlerFuture,
    WolverineMySqlMalformedPolicy, WolverineMySqlPollReport, WolverineMySqlPreflight,
    WolverineMySqlQueue, WolverineMySqlRejectedRow,
};
pub use tables::{
    WolverineMySqlDeadLetterBody, WolverineMySqlDeadLetterRow, WolverineMySqlStorageSnapshot,
    WolverineMySqlTables,
};

/// Engine receipt tag for Phase 2 MariaDB 13.1.2 interop profiles.
pub const WOLVERINE_MYSQL_ENGINE_TAG: &str = "mariadb-13.1.2";

/// Explicit zero Oracle MySQL credit tag required on every MariaDB 13.1.2 receipt.
pub const WOLVERINE_MYSQL_ORACLE_CREDIT: &str = "none";

/// Default Wolverine leader advisory lock name checked read-only after shutdown.
pub const WOLVERINE_MYSQL_LEADER_LOCK_NAME: &str = "wolverine_9999999";

/// Default Wolverine durability database in Phase 2 MariaDB interop runs.
pub const WOLVERINE_MYSQL_DEFAULT_STORAGE_DB: &str = "wolverine_app";

/// Default shared Wolverine SQL transport database in Phase 2 MariaDB interop runs.
pub const WOLVERINE_MYSQL_DEFAULT_TRANSPORT_DB: &str = "wolverine_queues";

/// Default isolated Raddle custody database in Phase 2 MariaDB interop runs.
pub const WOLVERINE_MYSQL_DEFAULT_RADDLE_DB: &str = "raddle_app";

/// Maximum MySQL/MariaDB identifier byte length before deterministic FNV-1a shortening.
pub const WOLVERINE_MYSQL_MAX_IDENTIFIER_BYTES: usize = 64;

/// Payload-free failure at the opt-in MariaDB/MySQL Wolverine interop boundary.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum WolverineMySqlError {
    /// Invalid interop configuration, identifier, or database isolation boundary.
    #[error("invalid wolverine mysql/mariadb interop configuration: {0}")]
    Invalid(&'static str),
    /// Shared Wolverine wire codec or metadata validation failed.
    #[error("wolverine wire boundary failed: {0}")]
    Wire(#[from] WolverineError),
    /// Underlying SQLx database failure (never exposes message payloads).
    #[error("wolverine mysql/mariadb database operation failed")]
    Database(#[from] sqlx::Error),
    /// Raddle MySQL outbox/custody operation failed.
    #[error("raddle mysql custody operation failed")]
    Outbox(#[from] crate::outbox::Error),
    /// Connected server did not report MariaDB as required by the `mariadb-13.1.2` profile.
    #[error("connected server is not mariadb; oracle_mysql_credit=none")]
    EngineMismatch,
    /// Queue or durability row violated `CHAR(36)` UUID or envelope invariants.
    #[error("malformed wolverine mysql/mariadb row: {0}")]
    MalformedRow(&'static str),
}

/// Validated configuration binding one Wolverine MariaDB/MySQL transport queue
/// to strictly separated databases (`wolverine_app`, `wolverine_queues`, `raddle_app`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WolverineMySqlConfig {
    /// Wolverine durability database (e.g. `wolverine_app`).
    pub storage_database: String,
    /// Shared Wolverine SQL transport database (e.g. `wolverine_queues`).
    pub transport_database: String,
    /// Isolated Raddle custody database (e.g. `raddle_app`).
    pub raddle_database: String,
    /// Queue suffix producing `wolverine_queue_<queue_name>`.
    pub queue_name: String,
    /// Whether `queue_order BIGINT NOT NULL AUTO_INCREMENT` deterministic ordering is enabled.
    pub deterministic_ordering: bool,
    /// Locally trusted Raddle ingress source namespace (never taken from wire headers).
    pub trusted_source: String,
    /// Locally trusted Raddle tenant identity (never overridden by wire `tenant-id`).
    pub trusted_tenant: String,
    /// Locally trusted Raddle subscription destination.
    pub trusted_destination: String,
    /// Default bounded dequeue batch size (`1..=256`).
    pub batch_size: u32,
}

impl WolverineMySqlConfig {
    /// Constructs a baseline configuration using Phase 2 isolated default databases.
    pub fn new(
        queue_name: impl Into<String>,
        trusted_source: impl Into<String>,
        trusted_tenant: impl Into<String>,
        trusted_destination: impl Into<String>,
    ) -> Self {
        Self {
            storage_database: WOLVERINE_MYSQL_DEFAULT_STORAGE_DB.to_owned(),
            transport_database: WOLVERINE_MYSQL_DEFAULT_TRANSPORT_DB.to_owned(),
            raddle_database: WOLVERINE_MYSQL_DEFAULT_RADDLE_DB.to_owned(),
            queue_name: queue_name.into(),
            deterministic_ordering: false,
            trusted_source: trusted_source.into(),
            trusted_tenant: trusted_tenant.into(),
            trusted_destination: trusted_destination.into(),
            batch_size: 50,
        }
    }

    /// Overrides the three strictly isolated databases (`storage`, `transport`, `raddle`).
    pub fn with_databases(
        mut self,
        storage_database: impl Into<String>,
        transport_database: impl Into<String>,
        raddle_database: impl Into<String>,
    ) -> Self {
        self.storage_database = storage_database.into();
        self.transport_database = transport_database.into();
        self.raddle_database = raddle_database.into();
        self
    }

    /// Enables or disables `queue_order` deterministic tie ordering (`MDB-Q3`).
    pub fn with_deterministic_ordering(mut self, enabled: bool) -> Self {
        self.deterministic_ordering = enabled;
        self
    }

    /// Sets the default dequeue batch size (`1..=256`).
    pub fn with_batch_size(mut self, batch_size: u32) -> Self {
        self.batch_size = batch_size;
        self
    }

    /// Validates identifiers, bounds, and hard database separation invariants.
    pub fn validate(&self) -> Result<(), WolverineMySqlError> {
        wolverine_mysql_validate_identifier(&self.storage_database)?;
        wolverine_mysql_validate_identifier(&self.transport_database)?;
        wolverine_mysql_validate_identifier(&self.raddle_database)?;
        wolverine_mysql_validate_identifier(&self.queue_name)?;

        if self
            .storage_database
            .eq_ignore_ascii_case(&self.raddle_database)
            || self
                .transport_database
                .eq_ignore_ascii_case(&self.raddle_database)
            || self
                .storage_database
                .eq_ignore_ascii_case(&self.transport_database)
        {
            return Err(WolverineMySqlError::Invalid(
                "storage, transport, and raddle databases must all be distinct",
            ));
        }

        validate_trusted_token(&self.trusted_source, "trusted source")?;
        validate_trusted_token(&self.trusted_tenant, "trusted tenant")?;
        SubscriptionName::try_new(self.trusted_destination.as_str())
            .map_err(|_| WolverineMySqlError::Invalid("invalid trusted destination"))?;

        if !(1..=256).contains(&self.batch_size) {
            return Err(WolverineMySqlError::Invalid(
                "batch size must be within 1..=256",
            ));
        }
        Ok(())
    }
}

/// Validates a lowercase ASCII MySQL/MariaDB identifier (`[a-z0-9_]`,
/// `1..=64` bytes).
pub fn wolverine_mysql_validate_identifier(value: &str) -> Result<(), WolverineMySqlError> {
    if value.is_empty()
        || value.len() > WOLVERINE_MYSQL_MAX_IDENTIFIER_BYTES
        || !value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    {
        return Err(WolverineMySqlError::Invalid(
            "identifier must be 1..=64 lowercase ASCII letters, digits, or underscores",
        ));
    }
    Ok(())
}

/// Shortens a MySQL/MariaDB identifier to `<= 64` bytes using a deterministic
/// 4-hex-char folded FNV-1a suffix matching `MySqlIdentifier.Shorten`.
pub fn wolverine_mysql_shorten_identifier(name: &str) -> String {
    if name.len() <= WOLVERINE_MYSQL_MAX_IDENTIFIER_BYTES {
        return name.to_owned();
    }
    let hash = fnv1a_folded_16(name.as_bytes());
    let prefix = &name[..WOLVERINE_MYSQL_MAX_IDENTIFIER_BYTES - 5];
    format!("{prefix}_{hash:04x}")
}

/// Computes Wolverine's ready queue table name (`wolverine_queue_<queue>`,
/// shortened to `<= 64` bytes).
pub fn wolverine_mysql_queue_table_name(queue_name: &str) -> Result<String, WolverineMySqlError> {
    wolverine_mysql_validate_identifier(queue_name)?;
    Ok(wolverine_mysql_shorten_identifier(&format!(
        "wolverine_queue_{queue_name}"
    )))
}

/// Computes Wolverine's scheduled queue table name
/// (`wolverine_queue_<queue>_scheduled`, shortened to `<= 64` bytes).
pub fn wolverine_mysql_scheduled_table_name(
    queue_name: &str,
) -> Result<String, WolverineMySqlError> {
    wolverine_mysql_validate_identifier(queue_name)?;
    Ok(wolverine_mysql_shorten_identifier(&format!(
        "wolverine_queue_{queue_name}_scheduled"
    )))
}

/// Formats a [`Uuid`] as Wolverine's `CHAR(36)` lowercase hyphenated ASCII
/// string (`GuidFormat=Char36`), distinct from Raddle's `BINARY(16)` key.
pub fn wolverine_mysql_format_char36_uuid(id: Uuid) -> String {
    id.hyphenated().to_string()
}

/// Parses a Wolverine `CHAR(36)` UUID column strictly: requires exact 36-byte
/// hyphenated ASCII format and rejects nil or malformed UUIDs.
pub fn wolverine_mysql_parse_char36_uuid(raw: &str) -> Result<Uuid, WolverineMySqlError> {
    let bytes = raw.as_bytes();
    if bytes.len() != 36
        || bytes[8] != b'-'
        || bytes[13] != b'-'
        || bytes[18] != b'-'
        || bytes[23] != b'-'
    {
        return Err(WolverineMySqlError::MalformedRow("invalid-char36-uuid"));
    }
    let parsed = Uuid::parse_str(raw)
        .map_err(|_| WolverineMySqlError::MalformedRow("invalid-char36-uuid"))?;
    if parsed.is_nil() {
        return Err(WolverineMySqlError::MalformedRow("nil-char36-uuid"));
    }
    Ok(parsed)
}

/// Converts a UTC timestamp into MariaDB `DATETIME(6)` (`NaiveDateTime` UTC,
/// microsecond precision, rounded up so scheduled deadlines never fire early).
pub fn wolverine_mysql_datetime6_utc(
    dt: DateTime<Utc>,
) -> Result<NaiveDateTime, WolverineMySqlError> {
    let nanos = dt.timestamp_subsec_nanos();
    if nanos >= 1_000_000_000 {
        return Err(WolverineMySqlError::Invalid(
            "timestamp subsecond nanoseconds out of range",
        ));
    }
    let round_up = (1_000 - nanos % 1_000) % 1_000;
    let rounded = dt
        .checked_add_signed(TimeDelta::nanoseconds(i64::from(round_up)))
        .filter(|time| (1000..=9999).contains(&time.year()))
        .ok_or(WolverineMySqlError::Invalid(
            "timestamp outside MariaDB DATETIME(6) range",
        ))?;
    Ok(rounded.naive_utc())
}

/// Constructs a canonical `mysql://<queue>[/<database>]` endpoint URI.
pub fn wolverine_mysql_queue_uri(
    queue_name: &str,
    database: Option<&str>,
) -> Result<WolverineEndpointUri, WolverineMySqlError> {
    wolverine_mysql_validate_identifier(queue_name)?;
    let raw = match database {
        Some(db) => {
            wolverine_mysql_validate_identifier(db)?;
            format!("{}://{queue_name}/{db}", SqlUriDialect::Mysql.scheme())
        }
        None => format!("{}://{queue_name}", SqlUriDialect::Mysql.scheme()),
    };
    Ok(WolverineEndpointUri::parse(&raw)?)
}

pub(crate) fn quote_mysql_ident(ident: &str) -> Result<String, WolverineMySqlError> {
    wolverine_mysql_validate_identifier(ident)?;
    Ok(format!("`{ident}`"))
}

pub(crate) fn validate_trusted_token(
    value: &str,
    label: &'static str,
) -> Result<(), WolverineMySqlError> {
    if value.trim().is_empty() || value.len() > 128 || value.chars().any(char::is_control) {
        return Err(WolverineMySqlError::Invalid(label));
    }
    Ok(())
}

fn fnv1a_folded_16(bytes: &[u8]) -> u16 {
    let mut hash: u32 = 0x811c_9dc5;
    for &byte in bytes {
        hash ^= u32::from(byte);
        hash = hash.wrapping_mul(0x0100_0193);
    }
    ((hash >> 16) ^ (hash & 0xFFFF)) as u16
}
