//! Opt-in Wolverine V6.62.0 PostgreSQL SQL-transport and durable-table
//! interoperability adapters (`PG-Q1..Q4`, `PG-EXT1`).
//!
//! All types in this module sit behind `feature = "wolverine-interop"` (default
//! disabled) and keep Raddle's `raddle_*` tables strictly separated from
//! Wolverine's `wolverine_*` and `wolverine_queue_*` tables. Zero SQLx
//! migrations are added or modified.

pub mod external;
pub mod harness;
pub mod queue;
pub mod tables;

use raddle::SubscriptionName;
use raddle_serialization::wolverine::{SqlUriDialect, WolverineEndpointUri, WolverineError};
use uuid::Uuid;

pub use external::{
    WolverinePgExternalConfig, WolverinePgExternalPollReport, WolverinePgExternalTable,
};
pub use harness::{
    WolverinePgPutReading, WolverinePgPutReadingAckOnly, WolverinePgPutReadingFail,
    WolverinePgReadingReceipt, WolverinePgWitnessRow, wolverine_pg_count_witness,
    wolverine_pg_default_binding, wolverine_pg_ensure_witness_table, wolverine_pg_record_witness,
};
pub use queue::{
    WolverinePgAcceptedMessage, WolverinePgEnqueueReceipt, WolverinePgMalformedPolicy,
    WolverinePgPollReport, WolverinePgQueue, WolverinePgRejectedRow, WolverinePgWakeup,
};
pub use tables::{
    WolverinePgControlPollReport, WolverinePgControlRow, WolverinePgDeadLetterBody,
    WolverinePgDeadLetterRow, WolverinePgIncomingRow, WolverinePgOutgoingRow,
    WolverinePgStorageSnapshot, WolverinePgTables,
};

/// PostgreSQL `LISTEN`/`NOTIFY` channel used by `Wolverine.Postgresql` queue wakeups.
pub const WOLVERINE_PG_WAKEUP_CHANNEL: &str = "wolverine_queue_wakeup";

/// Engine receipt tag for Phase 2 PostgreSQL 18.7 interop profiles.
pub const WOLVERINE_PG_ENGINE_TAG: &str = "postgresql-18.7";

/// Non-MySQL engine receipt tag for `oracle_mysql_credit`.
pub const WOLVERINE_PG_ORACLE_MYSQL_CREDIT: &str = "n/a";

/// Default Wolverine durability schema in Phase 2 interop runs.
pub const WOLVERINE_PG_DEFAULT_STORAGE_SCHEMA: &str = "wolverine_app";

/// Default shared Wolverine SQL transport schema in Phase 2 interop runs.
pub const WOLVERINE_PG_DEFAULT_TRANSPORT_SCHEMA: &str = "wolverine_queues";

/// Default isolated Raddle custody schema in Phase 2 interop runs.
pub const WOLVERINE_PG_DEFAULT_RADDLE_SCHEMA: &str = "raddle_app";

/// Maximum PostgreSQL identifier byte length before deterministic FNV-1a shortening.
pub const WOLVERINE_PG_MAX_IDENTIFIER_BYTES: usize = 63;

/// Default maximum control-queue envelope frame size (`4 MiB`).
pub const WOLVERINE_PG_DEFAULT_MAX_CONTROL_BYTES: usize = 4 * 1024 * 1024;

/// Payload-free failure at the opt-in PostgreSQL Wolverine interop boundary.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum WolverinePgError {
    /// Invalid interop configuration, identifier, or schema isolation boundary.
    #[error("invalid wolverine postgresql interop configuration: {0}")]
    Invalid(&'static str),
    /// Shared Wolverine wire codec or metadata validation failed.
    #[error("wolverine wire boundary failed: {0}")]
    Wire(#[from] WolverineError),
    /// Underlying SQLx database failure (never exposes message payloads).
    #[error("wolverine postgresql database operation failed")]
    Database(#[from] sqlx::Error),
    /// Atomic Raddle inbox custody staging failed.
    #[error("raddle postgresql custody staging failed")]
    Custody(#[from] crate::Error),
    /// Queue or durability table row violated expected identity or framing invariants.
    #[error("malformed wolverine postgresql row: {0}")]
    MalformedRow(&'static str),
}

/// Validated configuration binding one Wolverine PostgreSQL transport queue to
/// an isolated Raddle inbox custody boundary.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WolverinePgConfig {
    /// Wolverine durability schema (e.g. `wolverine_app`).
    pub storage_schema: String,
    /// Shared Wolverine SQL transport schema (e.g. `wolverine_queues`).
    pub transport_schema: String,
    /// Isolated Raddle custody schema (e.g. `raddle_app`).
    pub raddle_schema: String,
    /// Queue suffix producing `wolverine_queue_<queue_name>`.
    pub queue_name: String,
    /// Create ordered tables and use identity ties when both tables support them.
    pub deterministic_ordering: bool,
    /// Explicitly add missing ordering columns during provisioning. Off by default.
    pub migrate_legacy_queues: bool,
    /// Whether ready sends and scheduled promotions emit `pg_notify('wolverine_queue_wakeup', ...)`.
    pub queue_notifications: bool,
    /// Locally trusted Raddle ingress source namespace (never taken from wire headers).
    pub trusted_source: String,
    /// Locally trusted Raddle tenant identity (never overridden by wire `tenant-id`).
    pub trusted_tenant: String,
    /// Locally trusted Raddle subscription destination for staged inbox jobs.
    pub trusted_destination: String,
    /// Default bounded dequeue batch size (`1..=256`).
    pub batch_size: u32,
}

impl WolverinePgConfig {
    /// Constructs a baseline configuration using Phase 2 isolated default schemas.
    pub fn new(
        queue_name: impl Into<String>,
        trusted_source: impl Into<String>,
        trusted_tenant: impl Into<String>,
        trusted_destination: impl Into<String>,
    ) -> Self {
        Self {
            storage_schema: WOLVERINE_PG_DEFAULT_STORAGE_SCHEMA.to_owned(),
            transport_schema: WOLVERINE_PG_DEFAULT_TRANSPORT_SCHEMA.to_owned(),
            raddle_schema: WOLVERINE_PG_DEFAULT_RADDLE_SCHEMA.to_owned(),
            queue_name: queue_name.into(),
            deterministic_ordering: true,
            migrate_legacy_queues: false,
            queue_notifications: true,
            trusted_source: trusted_source.into(),
            trusted_tenant: trusted_tenant.into(),
            trusted_destination: trusted_destination.into(),
            batch_size: 50,
        }
    }

    /// Overrides the three strictly isolated schemas (`storage`, `transport`, `raddle`).
    pub fn with_schemas(
        mut self,
        storage_schema: impl Into<String>,
        transport_schema: impl Into<String>,
        raddle_schema: impl Into<String>,
    ) -> Self {
        self.storage_schema = storage_schema.into();
        self.transport_schema = transport_schema.into();
        self.raddle_schema = raddle_schema.into();
        self
    }

    /// `true` explicitly upgrades legacy tables on provision. `false` selects
    /// timestamp-only creation and reads, without removing existing columns.
    /// Omit this call to order new tables while adopting existing layouts.
    pub fn with_deterministic_ordering(mut self, enabled: bool) -> Self {
        self.deterministic_ordering = enabled;
        self.migrate_legacy_queues = enabled;
        self
    }

    /// Enables or disables `pg_notify('wolverine_queue_wakeup', ...)` emission.
    pub fn with_queue_notifications(mut self, enabled: bool) -> Self {
        self.queue_notifications = enabled;
        self
    }

    /// Sets the default dequeue batch size (`1..=256`).
    pub fn with_batch_size(mut self, batch_size: u32) -> Self {
        self.batch_size = batch_size;
        self
    }

    /// Validates all identifiers, bounds, and hard schema separation invariants.
    pub fn validate(&self) -> Result<(), WolverinePgError> {
        wolverine_pg_validate_identifier(&self.storage_schema)?;
        wolverine_pg_validate_identifier(&self.transport_schema)?;
        wolverine_pg_validate_identifier(&self.raddle_schema)?;
        wolverine_pg_validate_identifier(&self.queue_name)?;

        if self
            .storage_schema
            .eq_ignore_ascii_case(&self.raddle_schema)
            || self
                .transport_schema
                .eq_ignore_ascii_case(&self.raddle_schema)
            || self
                .storage_schema
                .eq_ignore_ascii_case(&self.transport_schema)
        {
            return Err(WolverinePgError::Invalid(
                "storage, transport, and raddle schemas must all be distinct",
            ));
        }

        validate_trusted_token(&self.trusted_source, "trusted source")?;
        validate_trusted_token(&self.trusted_tenant, "trusted tenant")?;
        SubscriptionName::try_new(self.trusted_destination.as_str())
            .map_err(|_| WolverinePgError::Invalid("invalid trusted destination"))?;

        if !(1..=256).contains(&self.batch_size) {
            return Err(WolverinePgError::Invalid(
                "batch size must be within 1..=256",
            ));
        }
        Ok(())
    }
}

/// Validates a lowercase ASCII PostgreSQL identifier (`[a-z0-9_]`, non-empty,
/// `<= 63` bytes).
pub fn wolverine_pg_validate_identifier(value: &str) -> Result<(), WolverinePgError> {
    if value.is_empty()
        || value.len() > WOLVERINE_PG_MAX_IDENTIFIER_BYTES
        || !value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    {
        return Err(WolverinePgError::Invalid(
            "identifier must be 1..=63 lowercase ASCII letters, digits, or underscores",
        ));
    }
    Ok(())
}

/// Shortens a PostgreSQL identifier to `<= 63` bytes using a deterministic
/// 4-hex-char folded FNV-1a suffix matching `PostgresqlIdentifier.Shorten`.
pub fn wolverine_pg_shorten_identifier(name: &str) -> String {
    if name.len() <= WOLVERINE_PG_MAX_IDENTIFIER_BYTES {
        return name.to_owned();
    }
    let hash = fnv1a_folded_16(name.as_bytes());
    let prefix = &name[..WOLVERINE_PG_MAX_IDENTIFIER_BYTES - 5];
    format!("{prefix}_{hash:04x}")
}

/// Computes Wolverine's ready queue table name (`wolverine_queue_<queue>`,
/// shortened to `<= 63` bytes).
pub fn wolverine_pg_queue_table_name(queue_name: &str) -> Result<String, WolverinePgError> {
    wolverine_pg_validate_identifier(queue_name)?;
    Ok(wolverine_pg_shorten_identifier(&format!(
        "wolverine_queue_{queue_name}"
    )))
}

/// Computes Wolverine's scheduled queue table name
/// (`wolverine_queue_<queue>_scheduled`, shortened to `<= 63` bytes).
pub fn wolverine_pg_scheduled_table_name(queue_name: &str) -> Result<String, WolverinePgError> {
    wolverine_pg_validate_identifier(queue_name)?;
    Ok(wolverine_pg_shorten_identifier(&format!(
        "wolverine_queue_{queue_name}_scheduled"
    )))
}

/// Computes the exact `pg_notify('wolverine_queue_wakeup', payload)` payload
/// (`"<transport_schema>.<ready_table>"`).
pub fn wolverine_pg_wakeup_payload(
    transport_schema: &str,
    queue_name: &str,
) -> Result<String, WolverinePgError> {
    wolverine_pg_validate_identifier(transport_schema)?;
    let table = wolverine_pg_queue_table_name(queue_name)?;
    Ok(format!("{transport_schema}.{table}"))
}

/// Constructs a canonical `postgresql://<queue>[/<database>]` endpoint URI.
pub fn wolverine_pg_queue_uri(
    queue_name: &str,
    database: Option<&str>,
) -> Result<WolverineEndpointUri, WolverinePgError> {
    wolverine_pg_validate_identifier(queue_name)?;
    let raw = match database {
        Some(db) => {
            wolverine_pg_validate_identifier(db)?;
            format!("{}://{queue_name}/{db}", SqlUriDialect::Postgresql.scheme())
        }
        None => format!("{}://{queue_name}", SqlUriDialect::Postgresql.scheme()),
    };
    Ok(WolverineEndpointUri::parse(&raw)?)
}

/// Constructs a canonical `dbcontrol://<node_id>` control queue URI.
pub fn wolverine_pg_control_uri(node_id: Uuid) -> WolverineEndpointUri {
    WolverineEndpointUri::DbControl {
        node_id: node_id.hyphenated().to_string(),
    }
}

pub(crate) fn quote_pg_ident(ident: &str) -> Result<String, WolverinePgError> {
    wolverine_pg_validate_identifier(ident)?;
    Ok(format!("\"{ident}\""))
}

pub(crate) fn validate_trusted_token(
    value: &str,
    label: &'static str,
) -> Result<(), WolverinePgError> {
    if value.trim().is_empty() || value.len() > 128 || value.chars().any(char::is_control) {
        return Err(WolverinePgError::Invalid(label));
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
