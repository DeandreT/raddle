//! Admission from an existing, externally owned SQL Server table.

use std::{
    collections::BTreeMap,
    future::Future,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::Arc,
    time::Duration,
};

use chrono::{DateTime, Utc};
use futures_util::io::{AsyncRead, AsyncWrite};
use raddle::{
    SubscriptionName,
    wire::{Envelope, EnvelopeLimits, WireMessage},
};
use tiberius::{Client, Row};
use tokio::sync::Mutex;
use uuid::Uuid;

use super::{Delivery, Error, Lane, Scope, Store, Work, destination, validate_key};
use crate::identifier;

/// Existing source in the same database as the inbox. The caller owns its DDL
/// and grants `SELECT` and `DELETE`; the listener only consumes authorized rows.
#[derive(Clone)]
pub struct ExternalTable {
    /// Trusted tenant. Table payloads cannot select it.
    pub tenant: String,
    /// Stable source identity within the tenant and inbox destination.
    pub source: String,
    /// Existing schema in the configured Store database.
    pub schema: String,
    /// Existing user table, never an internal `raddle_*` table.
    pub table: String,
    /// Single-column `uniqueidentifier` primary key.
    pub id_column: String,
    /// JSON input stored in a `varbinary` column.
    pub body_column: String,
    /// Immutable input time in a UTC `datetime2` column.
    pub timestamp_column: String,
    /// Optional `nvarchar` application type alias.
    pub alias_column: Option<String>,
    /// Registered alias used if the alias column is absent, NULL, or empty.
    pub default_alias: Option<String>,
    /// Exact local inbox destination.
    pub destination: String,
}

impl ExternalTable {
    /// Selects an existing table with conventional `id`, `body`, and `timestamp` columns.
    pub fn existing(tenant: &str, source: &str, schema: &str, table: &str, target: &str) -> Self {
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
            destination: target.into(),
        }
    }

    fn validate(&self, aliases: &ExternalTableAliases) -> Result<(), Error> {
        validate_key(&self.tenant)?;
        destination(&self.source)?;
        destination(&self.destination)?;
        if !identifier(&self.schema)
            || !identifier(&self.table)
            || self.table.to_ascii_lowercase().starts_with("raddle_")
        {
            return Err(Error::Invalid("external table name"));
        }
        let mut columns = vec![&self.id_column, &self.body_column, &self.timestamp_column];
        columns.extend(&self.alias_column);
        let mut seen = std::collections::BTreeSet::new();
        for column in columns {
            if !identifier(column) || !seen.insert(column.to_ascii_lowercase()) {
                return Err(Error::Invalid("external table columns"));
            }
        }
        if aliases.0.is_empty()
            || (self.default_alias.is_none() && self.alias_column.is_none())
            || self
                .default_alias
                .as_deref()
                .is_some_and(|alias| !aliases.0.contains_key(alias))
        {
            return Err(Error::Invalid("external table default or registered alias"));
        }
        Ok(())
    }

    fn qualified(&self) -> String {
        format!("[{}].[{}]", self.schema, self.table)
    }
}

/// Local admission bounds; no scheduler starts when configuring a listener.
#[derive(Clone, Copy)]
pub struct ExternalTableOptions {
    /// Delay between completed Host rounds.
    pub interval: Duration,
    /// Deadline for the entire page, including acquisition and commit.
    pub timeout: Duration,
    /// Bound on examined source rows per round.
    pub batch_size: u32,
    /// Maximum raw application-body bytes copied from the source per row.
    pub body_bytes: u32,
}

impl Default for ExternalTableOptions {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(1),
            timeout: Duration::from_secs(15),
            batch_size: 32,
            body_bytes: 256 * 1024,
        }
    }
}

impl ExternalTableOptions {
    fn validate(self) -> Result<(), Error> {
        let time = Duration::from_millis(1)..=Duration::from_secs(60);
        if !time.contains(&self.interval)
            || !time.contains(&self.timeout)
            || !(1..=256).contains(&self.batch_size)
            || !(1..=EnvelopeLimits::default().max_bytes as u32).contains(&self.body_bytes)
        {
            return Err(Error::Invalid("external table poll bounds"));
        }
        Ok(())
    }
}

type Decode = fn(Uuid, DateTime<Utc>, &[u8]) -> Option<Envelope>;

/// Explicit registered aliases for native application JSON bodies.
#[derive(Default)]
pub struct ExternalTableAliases(BTreeMap<String, Decode>);

impl ExternalTableAliases {
    /// Registers a bounded alias and the wire type to produce for that alias.
    pub fn register<M: WireMessage>(&mut self, alias: &str) -> Result<(), Error> {
        if alias.encode_utf16().count() > 128
            || SubscriptionName::try_new(alias).is_err()
            || SubscriptionName::try_new(M::NAME).is_err()
            || M::VERSION == 0
            || self.0.len() >= 256
            || self.0.contains_key(alias)
        {
            return Err(Error::Invalid("external table message alias"));
        }
        self.0.insert(alias.into(), |id, at, body| {
            catch_unwind(AssertUnwindSafe(|| {
                let message: M = serde_json::from_slice(body).ok()?;
                Envelope::with_identity(id, at, &message).ok()
            }))
            .ok()
            .flatten()
        });
        Ok(())
    }
}

/// Outcomes of a successfully completed round.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct ExternalTablePoll {
    /// Source rows selected as candidates.
    pub scanned: usize,
    /// Rows newly committed to native inbox custody.
    pub accepted: usize,
    /// Rows removed after observing exact existing inbox custody.
    pub duplicates: usize,
    /// Malformed or conflicting rows left at the source.
    pub retained: usize,
    /// Candidates consumed or locked by another poll or source writer.
    pub unavailable: usize,
    /// This same listener is already performing a round.
    pub busy: bool,
}

/// One registered external source. Construction never opens a client,
/// migrates the inbox, modifies the source schema, or starts a task.
pub struct ExternalTableListener {
    interval: Duration,
    run: Box<dyn Fn(DateTime<Utc>) -> Work<'static, ExternalTablePoll> + Send + Sync>,
}

impl ExternalTableListener {
    /// Binds the existing source to the supplied application Store.
    pub fn new<F, S, O>(
        store: Store<F>,
        table: ExternalTable,
        aliases: ExternalTableAliases,
        options: ExternalTableOptions,
    ) -> Result<Self, Error>
    where
        F: Fn() -> O + Send + Sync + 'static,
        O: Future<Output = Result<Client<S>, Error>> + Send + 'static,
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        table.validate(&aliases)?;
        options.validate()?;
        let poller = Arc::new(Poller {
            table,
            aliases,
            options,
            store,
            cursor: Mutex::new(None),
        });
        Ok(Self {
            interval: options.interval,
            run: Box::new(move |now| {
                let poller = Arc::clone(&poller);
                Box::pin(async move {
                    tokio::time::timeout(options.timeout, poller.poll(now))
                        .await
                        .map_err(|_| Error::Timeout)?
                })
            }),
        })
    }

    /// Suggested wait between bounded rounds.
    pub fn interval(&self) -> Duration {
        self.interval
    }

    /// Polls on demand. Each accepted row and its source deletion commit together.
    /// Earlier rows may already have committed if a later operation returns an error.
    pub async fn poll_once(&self, now: DateTime<Utc>) -> Result<ExternalTablePoll, Error> {
        (self.run)(now).await
    }
}

struct Poller<F> {
    store: Store<F>,
    table: ExternalTable,
    aliases: ExternalTableAliases,
    options: ExternalTableOptions,
    cursor: Mutex<Option<Uuid>>,
}

enum Outcome {
    Accepted,
    Duplicate,
    Retained,
    Unavailable,
}

impl<F, S, O> Poller<F>
where
    F: Fn() -> O + Send + Sync + 'static,
    O: Future<Output = Result<Client<S>, Error>> + Send + 'static,
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    async fn poll(self: Arc<Self>, now: DateTime<Utc>) -> Result<ExternalTablePoll, Error> {
        let delivery = Delivery::new(
            &self.table.source,
            Lane::Inbox,
            &self.table.destination,
            now,
        )?;
        let Ok(mut cursor) = self.cursor.try_lock() else {
            return Ok(ExternalTablePoll {
                busy: true,
                ..Default::default()
            });
        };
        let mut keys = self.keys(*cursor).await?;
        if keys.is_empty() && cursor.take().is_some() {
            keys = self.keys(None).await?;
        }
        let mut report = ExternalTablePoll {
            scanned: keys.len(),
            ..Default::default()
        };
        for key in keys {
            // Advancing iterates past retained invalid input; the next wrap revisits it.
            *cursor = Some(key);
            let poller = Arc::clone(&self);
            let delivery = delivery.clone();
            let result = self
                .store
                .transaction(&self.table.tenant, move |mut scope| {
                    Box::pin(async move { poller.transfer(&mut scope, &delivery, key).await })
                })
                .await;
            match result {
                Ok(Outcome::Accepted) => report.accepted += 1,
                Ok(Outcome::Duplicate) => report.duplicates += 1,
                Ok(Outcome::Retained) | Err(Error::Conflict) => report.retained += 1,
                Ok(Outcome::Unavailable) => report.unavailable += 1,
                Err(error) => return Err(error),
            }
        }
        Ok(report)
    }

    async fn keys(&self, after: Option<Uuid>) -> Result<Vec<Uuid>, Error> {
        let table = self.table.clone();
        let size = self.options.batch_size as i32;
        self.store
            .transaction(&self.table.tenant, move |mut scope| {
                Box::pin(async move {
                    check_shape(&mut scope, &table).await?;
                    let id = &table.id_column;
                    let name = table.qualified();
                    let rows = scope.client().query(
                    format!("SELECT TOP (@P1) [{id}] FROM {name} WITH (READPAST,READCOMMITTEDLOCK)
                        WHERE (@P2 IS NULL OR [{id}] > @P2) ORDER BY [{id}]"),
                    &[&size, &after],
                ).await?.into_first_result().await?;
                    rows.iter()
                        .map(|row| row.try_get::<Uuid, _>(0)?.ok_or(Error::Corrupt))
                        .collect()
                })
            })
            .await
    }

    async fn transfer(
        &self,
        scope: &mut Scope<'_, S>,
        delivery: &Delivery,
        key: Uuid,
    ) -> Result<Outcome, Error> {
        let name = self.table.qualified();
        let id = &self.table.id_column;
        let body = &self.table.body_column;
        let at = &self.table.timestamp_column;
        let alias = self.table.alias_column.as_ref().map_or_else(
            || "CONVERT(nvarchar(128),NULL), CAST(0 AS bit)".to_owned(),
            |column| {
                format!(
                "CASE WHEN DATALENGTH([{column}]) <= 256 THEN CONVERT(nvarchar(128),[{column}]) END,
                 CAST(CASE WHEN DATALENGTH([{column}]) > 256 THEN 1 ELSE 0 END AS bit)"
            )
            },
        );
        let row = scope
            .one(
                format!(
                    "SELECT CASE WHEN DATALENGTH([{body}]) <= @P2 THEN [{body}] END,
             DATEDIFF_BIG(microsecond, CONVERT(datetime2(6),'19700101',112), [{at}]), {alias}
             FROM {name} WITH (UPDLOCK,READPAST,READCOMMITTEDLOCK) WHERE [{id}]=@P1"
                ),
                &[&key, &(self.options.body_bytes as i32)],
            )
            .await?;
        let Some(row) = row else {
            return Ok(Outcome::Unavailable);
        };
        let Some(envelope) = self.decode(key, &row)? else {
            return Ok(Outcome::Retained);
        };
        let inserted = scope.stage_received(delivery, &envelope).await?;
        let count = scope
            .one(
                format!("DELETE FROM {name} WHERE [{id}]=@P1; SELECT @@ROWCOUNT;"),
                &[&key],
            )
            .await?
            .ok_or(Error::Corrupt)?;
        if count.try_get::<i32, _>(0)? != Some(1) {
            return Err(Error::Conflict);
        }
        Ok(if inserted {
            Outcome::Accepted
        } else {
            Outcome::Duplicate
        })
    }

    fn decode(&self, id: Uuid, row: &Row) -> Result<Option<Envelope>, Error> {
        if row.try_get::<bool, _>(3)? != Some(false) {
            return Ok(None);
        }
        let body = row.try_get::<&[u8], _>(0)?;
        let at = row
            .try_get::<i64, _>(1)?
            .and_then(DateTime::from_timestamp_micros);
        let alias = row
            .try_get::<&str, _>(2)?
            .filter(|value| !value.is_empty())
            .or(self.table.default_alias.as_deref());
        let Some(((body, at), decode)) = body
            .zip(at)
            .zip(alias.and_then(|alias| self.aliases.0.get(alias)))
        else {
            return Ok(None);
        };
        Ok(decode(id, at, body))
    }
}

async fn check_shape<S: AsyncRead + AsyncWrite + Unpin + Send>(
    scope: &mut Scope<'_, S>,
    table: &ExternalTable,
) -> Result<(), Error> {
    // Only a user table, not a view/synonym. Use catalog type IDs rather than
    // coercing a foreign row shape or updating the external schema.
    let row = scope.one(
        "DECLARE @id int = OBJECT_ID(@P1,N'U');
         SELECT CAST(CASE WHEN EXISTS(
           SELECT 1 FROM sys.indexes i
           JOIN sys.index_columns k ON k.object_id=i.object_id AND k.index_id=i.index_id
           JOIN sys.columns c ON c.object_id=k.object_id AND c.column_id=k.column_id
           WHERE i.object_id=@id AND i.is_primary_key=1 AND i.is_disabled=0
             AND k.key_ordinal=1 AND c.name=@P2 AND c.system_type_id=36
             AND NOT EXISTS(SELECT 1 FROM sys.index_columns extra
               WHERE extra.object_id=i.object_id AND extra.index_id=i.index_id
                 AND extra.key_ordinal>1)
         ) AND EXISTS(SELECT 1 FROM sys.columns WHERE object_id=@id AND name=@P3 AND system_type_id=165)
           AND EXISTS(SELECT 1 FROM sys.columns WHERE object_id=@id AND name=@P4 AND system_type_id=42)
           AND (@P5 IS NULL OR EXISTS(SELECT 1 FROM sys.columns
               WHERE object_id=@id AND name=@P5 AND system_type_id=231))
         THEN 1 ELSE 0 END AS bit);".into(),
        &[&table.qualified(), &table.id_column, &table.body_column, &table.timestamp_column, &table.alias_column],
    ).await?.ok_or(Error::Corrupt)?;
    if row.try_get::<bool, _>(0)? != Some(true) {
        return Err(Error::Invalid("external table shape or permissions"));
    }
    Ok(())
}
