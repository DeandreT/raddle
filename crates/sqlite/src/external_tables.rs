//! Atomic transfer from an application-owned table in the same SQLite file.

use std::collections::HashMap;
#[cfg(feature = "host")]
use std::time::Duration;

use chrono::{DateTime, Utc};
use raddle::wire::{Envelope, WireMessage};
#[cfg(feature = "host")]
use raddle_host::{ServiceContext, ServiceFailure};
use uuid::Uuid;

use crate::{Delivery, DeliveryKind, Error, Store};

/// Application-owned source table and distinct text columns.
pub struct Table {
    /// SQLite table in `main`; configure naming prefixes here.
    pub name: String,
    /// TEXT primary key containing the original UUID.
    pub id: String,
    /// TEXT or BLOB containing the message's JSON body.
    pub body: String,
    /// TEXT original creation time in RFC 3339.
    pub timestamp: String,
    /// Optional TEXT message alias. Use a registered alias or NULL for the default.
    pub alias: Option<String>,
}

/// Result of one bounded transfer transaction.
pub struct PollReport {
    /// Source rows moved to durable inbox custody, including exact known duplicates.
    pub transferred: u32,
    /// Durable delivery IDs from successful transfers in source order.
    pub jobs: Vec<Uuid>,
    /// Malformed, oversized or unregistered source rows retained for correction.
    pub retained: u32,
    /// Last examined source identity when another page may be available.
    pub next_after: Option<String>,
}

type Decode = fn(Uuid, DateTime<Utc>, &[u8]) -> Option<Envelope>;

/// Trusted tenant and destination for one local-inbox external table listener.
pub struct Listener {
    store: Store,
    tenant: String,
    source: String,
    delivery: Delivery,
    table: Table,
    aliases: HashMap<String, Decode>,
    default: Option<Decode>,
}

impl Listener {
    /// Binds an application-owned table without mutating it. The caller
    /// authorizes this source, tenant and destination together. Run only
    /// with SQLite durability appropriate for the source data.
    pub fn new(
        store: Store,
        tenant: &str,
        source: &str,
        table: Table,
        delivery: Delivery,
    ) -> Result<Self, Error> {
        let mut columns = vec![
            table.id.as_str(),
            table.body.as_str(),
            table.timestamp.as_str(),
        ];
        columns.extend(table.alias.as_deref());
        if !identifier(&table.name)
            || table.name.to_ascii_lowercase().starts_with("raddle_")
            || columns.iter().any(|name| !identifier(name))
            || tenant.is_empty()
            || tenant.len() > 128
            || source.is_empty()
            || source.len() > 128
            || delivery.kind != DeliveryKind::Local
        {
            return Err(Error::Invalid("invalid external table binding"));
        }
        let mut keys = columns
            .iter()
            .map(|name| name.to_ascii_lowercase())
            .collect::<Vec<_>>();
        keys.sort_unstable();
        if keys.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(Error::Invalid("duplicate external table column"));
        }
        delivery.validate()?;
        Ok(Self {
            store,
            tenant: tenant.into(),
            source: source.into(),
            delivery,
            table,
            aliases: HashMap::new(),
            default: None,
        })
    }

    /// Registers the codec used for missing or empty aliases.
    pub fn set_default<M: WireMessage>(&mut self) {
        self.default = Some(decode::<M>);
    }

    /// Registers a nonempty exact alias and refuses duplicates.
    pub fn register<M: WireMessage>(&mut self, alias: &str) -> Result<(), Error> {
        if alias.is_empty()
            || alias.len() > 128
            || alias.chars().any(char::is_control)
            || self.aliases.contains_key(alias)
            || self.table.alias.is_none()
        {
            return Err(Error::Invalid("invalid external table alias"));
        }
        self.aliases.insert(alias.into(), decode::<M>);
        Ok(())
    }

    /// Creates the application's conventional table shape if absent; never
    /// alters an existing table. The source must provide stable unique IDs.
    pub async fn provision_source(&self) -> Result<(), Error> {
        let table = &self.table;
        let extra = table
            .alias
            .as_ref()
            .map_or_else(String::new, |alias| format!(",\"{alias}\" TEXT"));
        let ddl = format!(
            "CREATE TABLE IF NOT EXISTS main.\"{}\" (
                \"{}\" TEXT PRIMARY KEY NOT NULL,
                \"{}\" TEXT NOT NULL,
                \"{}\" TEXT NOT NULL{}
             )",
            table.name, table.id, table.body, table.timestamp, extra
        );
        let mut scope = self.store.begin().await?;
        sqlx::query(&ddl).execute(scope.connection()).await?;
        scope.commit(Utc::now()).await
    }

    /// Polls an existing source as a regular Host service. The caller must
    /// provision owned sources explicitly before startup. Invalid source
    /// rows stay in the table; the cursor advances to healthy neighbors and
    /// wraps to retry corrected rows.
    #[cfg(feature = "host")]
    pub async fn run_hosted(
        &self,
        interval: Duration,
        batch: u16,
        mut context: ServiceContext,
    ) -> Result<(), ServiceFailure> {
        if !(Duration::from_millis(1)..=Duration::from_secs(60)).contains(&interval)
            || !(1..=32).contains(&batch)
        {
            return Err(ServiceFailure::Permanent);
        }
        let shutdown = context.shutdown();
        let mut after = None;
        while !*shutdown.borrow() {
            match self.poll_once(after.as_deref(), batch).await {
                Ok(report) => {
                    after = report.next_after;
                    context.set_ready(true);
                }
                Err(Error::Capacity) => context.set_ready(false),
                Err(Error::Database(_)) => return Err(ServiceFailure::Transient),
                Err(_) => return Err(ServiceFailure::Permanent),
            }
            tokio::select! {
                biased;
                () = context.cancelled() => return Ok(()),
                () = tokio::time::sleep(interval) => {}
            }
        }
        Ok(())
    }

    /// Reads one page in primary-key order and moves valid rows atomically.
    /// Pass the returned cursor to reach healthy rows after a retained row.
    /// The source timestamp provides stable message identity and due time.
    pub async fn poll_once(&self, after: Option<&str>, limit: u16) -> Result<PollReport, Error> {
        if !(1..=32).contains(&limit) || self.default.is_none() && self.aliases.is_empty() {
            return Err(Error::Invalid(
                "external table limit or registration is invalid",
            ));
        }
        let table = &self.table;
        let alias = table
            .alias
            .as_ref()
            .map_or_else(|| "NULL".to_owned(), |name| format!("\"{name}\""));
        let select = format!(
            "SELECT \"{id}\" AS source_id,
                    CASE WHEN length(CAST(\"{body}\" AS BLOB)) <= 1048576
                         THEN CAST(\"{body}\" AS BLOB) END AS body,
                    CAST(\"{timestamp}\" AS BLOB) AS source_time,
                    CASE WHEN length(CAST({alias} AS BLOB)) <= 128
                         THEN CAST({alias} AS BLOB) END AS source_alias,
                    COALESCE(length(CAST({alias} AS BLOB)) > 128, 0) AS oversized_alias
             FROM main.\"{name}\" WHERE (?1 IS NULL OR \"{id}\" > ?1)
             ORDER BY \"{id}\" LIMIT ?2",
            id = table.id,
            body = table.body,
            timestamp = table.timestamp,
            name = table.name,
        );
        let delete = format!(
            "DELETE FROM main.\"{}\" WHERE \"{}\"=?",
            table.name, table.id
        );
        let mut scope = self.store.begin().await?;
        let rows: Vec<SourceRow> = sqlx::query_as(&select)
            .bind(after)
            .bind(i64::from(limit))
            .fetch_all(scope.connection())
            .await?;
        let next_after = (rows.len() == usize::from(limit))
            .then(|| rows.last().map(|row| row.source_id.clone()))
            .flatten();
        let mut report = PollReport {
            transferred: 0,
            jobs: Vec::new(),
            retained: 0,
            next_after,
        };
        for row in rows {
            let Some((envelope, timestamp)) = self.envelope(&row) else {
                report.retained += 1;
                continue;
            };
            let mut delivery = self.delivery.clone();
            delivery.available_at = timestamp;
            report.jobs.extend(
                scope
                    .stage(&self.source, &self.tenant, &envelope, &[delivery])
                    .await?,
            );
            let removed = sqlx::query(&delete)
                .bind(&row.source_id)
                .execute(scope.connection())
                .await?;
            if removed.rows_affected() != 1 {
                return Err(Error::Invalid("external table identity is not unique"));
            }
            report.transferred += 1;
        }
        scope.commit(Utc::now()).await?;
        Ok(report)
    }

    fn envelope(&self, row: &SourceRow) -> Option<(Envelope, DateTime<Utc>)> {
        if row.oversized_alias {
            return None;
        }
        let decode = match row.source_alias.as_deref() {
            None | Some(b"") => self.default?,
            Some(alias) => *self.aliases.get(std::str::from_utf8(alias).ok()?)?,
        };
        let id = Uuid::parse_str(&row.source_id).ok()?;
        let time = std::str::from_utf8(row.source_time.as_deref()?).ok()?;
        let timestamp = DateTime::parse_from_rfc3339(time).ok()?.to_utc();
        let envelope = decode(id, timestamp, row.body.as_deref()?)?;
        Some((envelope, timestamp))
    }
}

#[derive(sqlx::FromRow)]
struct SourceRow {
    source_id: String,
    body: Option<Vec<u8>>,
    source_time: Option<Vec<u8>>,
    source_alias: Option<Vec<u8>>,
    oversized_alias: bool,
}

fn decode<M: WireMessage>(id: Uuid, timestamp: DateTime<Utc>, bytes: &[u8]) -> Option<Envelope> {
    let message = serde_json::from_slice::<M>(bytes).ok()?;
    Envelope::with_identity(id, timestamp, &message).ok()
}

fn identifier(value: &str) -> bool {
    value.len() <= 63
        && value
            .bytes()
            .next()
            .is_some_and(|byte| byte.is_ascii_alphabetic() || byte == b'_')
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}
