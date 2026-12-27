use std::{collections::BTreeMap, time::Duration};

use chrono::{DateTime, Utc};
use raddle::wire::{Envelope, WireMessage};
use serde_json::Value;
use uuid::Uuid;

use super::Error;

/// Trusted listener binding and configurable MySQL-family column names.
#[derive(Clone)]
pub struct Config {
    /// Authorized tenant. Input content never overrides it.
    pub tenant: String,
    /// Stable source namespace scoped to the tenant.
    pub source: String,
    /// Catalog on the same transactional server as the framework store.
    pub schema: String,
    /// External table name.
    pub table: String,
    /// `CHAR(36)` UUID primary-key column. Defaults to `id`.
    pub id_column: String,
    /// `LONGBLOB` JSON application-body column. Defaults to `body`.
    pub body_column: String,
    /// Diagnostic `DATETIME` column. Defaults to `timestamp`.
    pub timestamp_column: String,
    /// Optional `VARCHAR` type alias column.
    pub alias_column: Option<String>,
    /// Type used with no alias column or a null/empty alias.
    pub default_alias: Option<String>,
    /// Trusted local inbox destination.
    pub destination: String,
}

impl Config {
    /// Constructs a binding with conventional MySQL-family column names.
    pub fn new(tenant: &str, source: &str, schema: &str, table: &str, destination: &str) -> Self {
        Self {
            tenant: tenant.into(),
            source: source.into(),
            schema: schema.into(),
            table: table.into(),
            id_column: "id".into(),
            body_column: "body".into(),
            timestamp_column: "timestamp".into(),
            alias_column: None,
            default_alias: None,
            destination: destination.into(),
        }
    }

    pub(super) fn validate(&self) -> Result<(), Error> {
        if [&self.tenant, &self.source, &self.destination]
            .into_iter()
            .any(|value| !bounded(value, 128))
        {
            return Err(Error::Invalid("invalid trusted binding"));
        }
        for name in [&self.schema, &self.table] {
            validate_identifier(name)?;
        }
        let mut columns = vec![&self.id_column, &self.body_column, &self.timestamp_column];
        columns.extend(self.alias_column.as_ref());
        let mut seen = std::collections::BTreeSet::new();
        for column in columns {
            validate_identifier(column)?;
            if !seen.insert(column.to_ascii_lowercase()) {
                return Err(Error::Invalid("duplicate column names"));
            }
        }
        if self.default_alias.is_none() && self.alias_column.is_none() {
            return Err(Error::Invalid("default type or alias column required"));
        }
        if self.table.to_ascii_lowercase().starts_with("raddle_mysql_") {
            return Err(Error::Invalid("reserved source table name"));
        }
        Ok(())
    }

    pub(super) fn qualified(&self) -> String {
        format!("{}.{}", quote(&self.schema), quote(&self.table))
    }

    pub(super) fn definition(&self) -> Result<Vec<u8>, Error> {
        serde_json::to_vec(&(
            &self.id_column,
            &self.body_column,
            &self.timestamp_column,
            &self.alias_column,
            &self.destination,
        ))
        .map_err(|_| Error::Invalid("invalid source definition"))
    }
}

/// Bounded, explicitly caller-driven polling options.
#[derive(Clone, Debug)]
pub struct Options {
    /// Suggested host polling interval. The listener does not start a timer.
    pub interval: Duration,
    /// Maximum source candidates per poll, 1..=256.
    pub batch_size: u32,
    /// Allows only explicit source-table provisioning.
    pub control_source: bool,
    /// Maximum raw body bytes transferred per row, 1..=1 MiB.
    pub body_bytes: u32,
    /// Maximum raw alias bytes transferred per row, 1..=4096.
    pub alias_bytes: u32,
    /// Maximum retained quarantine occurrences per bound source.
    pub quarantine_rows: u32,
    /// Maximum retained quarantine payload bytes per bound source.
    pub quarantine_bytes: u64,
    /// Deadline for a caller-polled operation, including connection acquisition.
    pub operation_timeout: Duration,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(10),
            batch_size: 100,
            control_source: false,
            body_bytes: 1_048_576,
            alias_bytes: 4096,
            quarantine_rows: 1000,
            quarantine_bytes: 16 * 1_048_576,
            operation_timeout: Duration::from_secs(30),
        }
    }
}

impl Options {
    pub(super) fn validate(&self) -> Result<(), Error> {
        let deadlines = Duration::from_millis(1)..=Duration::from_secs(60);
        if !deadlines.contains(&self.interval)
            || !deadlines.contains(&self.operation_timeout)
            || !(1..=256).contains(&self.batch_size)
            || !(1..=1_048_576).contains(&self.body_bytes)
            || !(1..=4096).contains(&self.alias_bytes)
            || !(1..=10_000).contains(&self.quarantine_rows)
        {
            return Err(Error::Invalid("invalid polling or quarantine bounds"));
        }
        Ok(())
    }
}

type Decode =
    Box<dyn Fn(Uuid, DateTime<Utc>, Value) -> Result<Envelope, &'static str> + Send + Sync>;

/// Explicit registration of typed application bodies, independent of producer runtime types.
#[derive(Default)]
pub struct Aliases(BTreeMap<String, Decode>);

impl Aliases {
    /// Registers a JSON application body and its native wire contract.
    pub fn register<M: WireMessage>(&mut self, alias: &str) -> Result<(), Error> {
        if !bounded(alias, 4096)
            || self.0.len() >= 256
            || self.contains(alias)
            || M::VERSION == 0
            || raddle::SubscriptionName::try_new(M::NAME).is_err()
        {
            return Err(Error::Invalid("invalid or duplicate type alias"));
        }
        self.0.insert(
            alias.into(),
            Box::new(|id, now, body| {
                let value: M = serde_json::from_value(body).map_err(|_| "invalid-body")?;
                Envelope::with_identity(id, now, &value).map_err(|_| "invalid-envelope")
            }),
        );
        Ok(())
    }

    pub(super) fn contains(&self, alias: &str) -> bool {
        self.0.contains_key(alias)
    }

    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(super) fn decode(
        &self,
        alias: Option<&str>,
        id: Uuid,
        body: &[u8],
        now: DateTime<Utc>,
    ) -> Result<Envelope, &'static str> {
        let decoder = self
            .0
            .get(alias.ok_or("missing-alias")?)
            .ok_or("unknown-alias")?;
        let json: Value = serde_json::from_slice(body).map_err(|_| "invalid-body")?;
        let protected = |value: &Value| {
            value
                .get("format")
                .and_then(Value::as_str)
                .is_some_and(|s| s.starts_with("raddle-aes"))
        };
        if protected(&json)
            || (["id", "contract", "version", "created_at"]
                .iter()
                .all(|key| json.get(key).is_some())
                && json.get("payload").is_some_and(protected))
            || Envelope::from_slice(body, Default::default()).is_ok()
            || json.as_str().is_some_and(|text| text.starts_with("RDSB1"))
        {
            return Err("unsupported-wire-framing");
        }
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| decoder(id, now, json)))
            .map_err(|_| "decoder-panic")?
    }
}

pub(crate) fn bounded(text: &str, max: usize) -> bool {
    !text.trim().is_empty() && text.len() <= max && !text.chars().any(char::is_control)
}

fn validate_identifier(name: &str) -> Result<(), Error> {
    if name.is_empty()
        || name.len() > 64
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
    {
        return Err(Error::Invalid("invalid SQL identifier"));
    }
    Ok(())
}

pub(super) fn quote(name: &str) -> String {
    format!("`{name}`")
}
