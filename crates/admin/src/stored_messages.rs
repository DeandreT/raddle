//! Explicit PostgreSQL inspection before starting application workers.

use std::{collections::BTreeSet, io::Write, time::Duration};

use raddle_messaging::DurableEndpoint;
use raddle_postgres::{Store, Worker};
use serde::Serialize;

/// One authorized application slice. Use a public alias, never a connection URL.
#[derive(Clone, Copy)]
pub struct Scope<'a> {
    /// Stable operator-facing store name.
    pub store_name: &'a str,
    /// Trusted tenant, independent of message headers.
    pub tenant: &'a str,
    /// Trusted producer or ingress identity.
    pub source: &'a str,
    /// Local subscription owned by this application.
    pub destination: &'a str,
}

/// The actual receiver registrations, after configuration and before startup.
pub enum Registry<'a> {
    /// Transactional handlers select names before applying codec migrations.
    Worker(&'a Worker),
    /// Direct and policy handlers select exact name and version.
    Durable(&'a DurableEndpoint),
}

/// An application's decision for a single store. Default startup does no I/O.
#[derive(Default)]
pub enum Inspection<'a> {
    /// No check requested.
    #[default]
    Unchecked,
    /// No configured store.
    Absent,
    /// This provider cannot perform this inspection.
    Unsupported,
    /// Inspect local PostgreSQL jobs with the given receiver registry.
    Postgres(&'a Store, Registry<'a>),
}

/// Only `Checked` with no findings means a successful clean scan.
#[derive(Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    /// The entire selected slice was inspected.
    Checked,
    /// No store or no visible jobs table.
    Absent,
    /// Unsupported provider or incompatible schema.
    Unsupported,
    /// Disabled or no matching application registry.
    Unchecked,
    /// Invalid scope, unreadable metadata, timeout or database failure.
    Failed,
}

/// Mutually exclusive local custody locations.
#[derive(Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Location {
    /// Ready or leased local work, including retries.
    Incoming,
    /// Pending explicit bookings.
    Scheduled,
    /// Current, unarchived dead letters.
    DeadLetter,
}

/// One unrecognized wire identity at one location.
#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct Finding {
    /// Exact stored contract.
    pub contract: String,
    /// Stored schema version.
    pub version: u32,
    /// Current custody.
    pub location: Location,
    /// Number of matching jobs.
    pub count: i64,
}

/// Payload-free description, suitable for JSON serialization.
#[derive(Debug, Serialize)]
pub struct Report {
    /// Logical identity derived only from the public alias.
    pub store_uri: String,
    /// Whether the selected store was checked.
    pub status: Status,
    /// Empty on incomplete checks; always inspect `status`.
    pub unknown: Vec<Finding>,
}

impl Report {
    /// Write one JSON warning for unknown types only. Call explicitly at startup.
    pub fn warn_if_unknown(&self, mut output: impl Write) -> std::io::Result<()> {
        if !self.unknown.is_empty() {
            serde_json::to_writer(
                &mut output,
                &serde_json::json!({"unknown_stored_messages": self}),
            )?;
            writeln!(output)?;
        }
        Ok(())
    }
}

impl Inspection<'_> {
    /// Describe only the selected store. No migration, claim, decoding of
    /// application payloads, or delivery takes place.
    pub async fn describe(self, scope: Scope<'_>) -> Report {
        let valid_alias = !scope.store_name.is_empty()
            && scope.store_name.len() <= 128
            && scope
                .store_name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b));
        let mut report = Report {
            store_uri: if valid_alias {
                format!("postgresql://{}", scope.store_name)
            } else {
                String::new()
            },
            status: Status::Failed,
            unknown: Vec::new(),
        };
        if !valid_alias
            || [scope.source, scope.tenant, scope.destination]
                .iter()
                .any(|s| s.is_empty() || s.len() > 128)
        {
            return report;
        }
        report.status = match self {
            Self::Unchecked => Status::Unchecked,
            Self::Absent => Status::Absent,
            Self::Unsupported => Status::Unsupported,
            Self::Postgres(store, registry) => {
                match tokio::time::timeout(Duration::from_secs(20), scan(store, registry, scope))
                    .await
                {
                    Ok(Ok(rows)) => {
                        report.unknown = rows;
                        Status::Checked
                    }
                    Ok(Err(status)) => status,
                    Err(_) => Status::Failed,
                }
            }
        };
        report
    }
}

async fn scan(
    store: &Store,
    registry: Registry<'_>,
    scope: Scope<'_>,
) -> Result<Vec<Finding>, Status> {
    let known: BTreeSet<(&str, Option<u32>)> = match registry {
        Registry::Worker(worker) => worker
            .registered_contracts(store, scope.destination)
            .ok_or(Status::Unchecked)?
            .map(|name| (name, None))
            .collect(),
        Registry::Durable(endpoint) => endpoint
            .registered_contracts(store, scope.destination)
            .ok_or(Status::Unchecked)?
            .map(|(name, v)| (name.as_str(), Some(*v)))
            .collect(),
    };
    let mut tx = store.begin().await.map_err(|_| Status::Failed)?;
    for sql in [
        "SET TRANSACTION READ ONLY",
        "SET LOCAL statement_timeout='15s'",
    ] {
        sqlx::query(sql)
            .execute(tx.connection())
            .await
            .map_err(|_| Status::Failed)?;
    }
    let rows = sqlx::query_as::<_, (String, i64, i32, i64)>(include_str!("stored_messages.sql"))
        .bind(scope.tenant)
        .bind(scope.source)
        .bind(scope.destination)
        .fetch_all(tx.connection())
        .await;
    tx.rollback().await.map_err(|_| Status::Failed)?;
    let rows =
        rows.map_err(
            |error| match error.as_database_error().and_then(|e| e.code()).as_deref() {
                Some("42P01") => Status::Absent,
                Some("42703") => Status::Unsupported,
                _ => Status::Failed,
            },
        )?;
    let mut unknown = Vec::new();
    for (contract, v, place, count) in rows {
        let version = u32::try_from(v)
            .ok()
            .filter(|v| *v > 0)
            .ok_or(Status::Failed)?;
        if known.contains(&(contract.as_str(), None))
            || known.contains(&(contract.as_str(), Some(version)))
        {
            continue;
        }
        let location = match place {
            0 => Location::Incoming,
            1 => Location::Scheduled,
            2 => Location::DeadLetter,
            _ => return Err(Status::Failed),
        };
        unknown.push(Finding {
            contract,
            version,
            location,
            count,
        });
    }
    Ok(unknown)
}
