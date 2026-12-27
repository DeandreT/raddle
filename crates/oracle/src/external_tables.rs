//! Transfer application-owned Oracle table rows into ordinary inbox custody.

use std::{collections::HashMap, sync::Arc};

use chrono::{DateTime, Utc};
use oracle::{Connection, sql_type::Blob};
use raddle::{
    SubscriptionName,
    wire::{Envelope, WireMessage},
};
use uuid::Uuid;

use crate::{
    DeliveryKey, Error, Lane, Store, encode, insert, optional, read_blob, transaction, valid_tenant,
};

/// Exact Oracle identifiers. Names are quoted, so letter case is significant.
pub struct Table {
    /// Optional owning schema. `None` uses the connection's current schema.
    pub schema: Option<String>,
    /// Source table name.
    pub name: String,
    /// `RAW(16)` primary key column.
    pub id: String,
    /// `BLOB` containing the registered application JSON body.
    pub body: String,
    /// `TIMESTAMP WITH TIME ZONE` column used as the envelope creation time.
    pub timestamp: String,
    /// Optional `VARCHAR2` alias column.
    pub alias: Option<String>,
}

/// Cursor over source keys, including keys for rows that remain in the source.
#[derive(Clone, Debug)]
pub struct Cursor(Vec<u8>);

/// Outcome after the source and inbox transaction committed.
pub struct Page {
    /// Exact custody keys, including byte-identical prior admissions.
    pub transferred: Vec<DeliveryKey>,
    /// Scanned rows that could not be moved, including locked rows.
    pub retained: u32,
    /// Continue after the last scanned key or restart from `None` next cycle.
    pub next_after: Option<Cursor>,
}

type Decode = fn(Uuid, DateTime<Utc>, &[u8]) -> Option<Envelope>;

#[derive(Clone)]
struct Binding {
    tenant: String,
    destination: SubscriptionName,
    table: String,
    id: String,
    timestamp: String,
    body: String,
    alias: Option<String>,
    default: Option<Decode>,
    types: HashMap<String, Decode>,
}

/// Caller-polled intake into one trusted tenant and destination.
pub struct Listener {
    store: Store,
    binding: Arc<Binding>,
}

impl Listener {
    /// Validates configuration without connecting or creating a table.
    pub fn new(
        store: Store,
        tenant: &str,
        destination: SubscriptionName,
        table: Table,
    ) -> Result<Self, Error> {
        if !valid_tenant(tenant) || tenant.chars().any(char::is_control) {
            return Err(Error::Invalid("invalid external table tenant"));
        }
        let name = identifier(&table.name)?;
        let table_name = match table.schema {
            Some(schema) => format!("{}.{name}", identifier(&schema)?),
            None => name,
        };
        let id = identifier(&table.id)?;
        let timestamp = identifier(&table.timestamp)?;
        let body = identifier(&table.body)?;
        let alias = table.alias.as_deref().map(identifier).transpose()?;
        if id == body
            || id == timestamp
            || body == timestamp
            || alias
                .as_ref()
                .is_some_and(|alias| alias == &id || alias == &body || alias == &timestamp)
        {
            return Err(Error::Invalid("duplicate external table columns"));
        }
        Ok(Self {
            store,
            binding: Arc::new(Binding {
                tenant: tenant.into(),
                destination,
                table: table_name,
                id,
                timestamp,
                body,
                alias,
                default: None,
                types: HashMap::new(),
            }),
        })
    }

    /// Registers the type for rows without an alias.
    pub fn set_default<M: WireMessage>(&mut self) {
        Arc::make_mut(&mut self.binding).default = Some(decode::<M>);
    }

    /// Registers an exact source alias for a stable wire contract.
    pub fn register<M: WireMessage>(&mut self, alias: &str) -> Result<(), Error> {
        let binding = Arc::make_mut(&mut self.binding);
        if alias.is_empty()
            || alias.len() > 128
            || alias.chars().any(char::is_control)
            || binding.types.contains_key(alias)
        {
            return Err(Error::Invalid("invalid or duplicate external table alias"));
        }
        binding.types.insert(alias.into(), decode::<M>);
        Ok(())
    }

    /// Creates a new source table explicitly. An existing table is an error.
    /// Ordinary polling never issues DDL.
    pub async fn provision_source(&self) -> Result<(), Error> {
        let binding = Arc::clone(&self.binding);
        self.store
            .run(move |connection| {
                let types = binding
                    .alias
                    .as_deref()
                    .map_or_else(String::new, |alias| format!(",{alias} VARCHAR2(4000)"));
                connection.execute(
                    &format!(
                        "CREATE TABLE {} ({} RAW(16) PRIMARY KEY, {} BLOB NOT NULL,
                 {} TIMESTAMP WITH TIME ZONE NOT NULL{types})",
                        binding.table, binding.id, binding.body, binding.timestamp,
                    ),
                    &[],
                )?;
                Ok(())
            })
            .await
    }

    /// Scans a bounded page. Canonical inbox admission and deletion of the
    /// locked source rows commit together. Malformed and unregistered rows
    /// remain in the source. A stopped caller must reconcile by custody key
    /// because dispatched OCI work can still finish on the blocking thread.
    pub async fn poll_once(&self, after: Option<Cursor>, limit: u16) -> Result<Page, Error> {
        if !(1..=32).contains(&limit) {
            return Err(Error::Invalid(
                "external table page must be 1 through 32 rows",
            ));
        }
        let binding = Arc::clone(&self.binding);
        self.store
            .run(move |connection| {
                transaction(connection, || binding.poll(connection, after, limit))
            })
            .await
    }
}

impl Binding {
    fn poll(
        &self,
        connection: &Connection,
        after: Option<Cursor>,
        limit: u16,
    ) -> Result<Page, Error> {
        let mut sql = format!("SELECT {} FROM {}", self.id, self.table);
        if after.is_some() {
            sql.push_str(&format!(" WHERE {} > :after_id", self.id));
        }
        sql.push_str(&format!(" ORDER BY {}", self.id));
        let scan = format!("SELECT * FROM ({sql}) WHERE ROWNUM <= :page_size");
        let limit = u32::from(limit);
        let keys: Vec<Vec<u8>> = match after {
            Some(after) => connection
                .query_as(&scan, &[&after.0, &limit])?
                .collect::<oracle::Result<_>>()?,
            None => connection
                .query_as(&scan, &[&limit])?
                .collect::<oracle::Result<_>>()?,
        };
        let alias = self
            .alias
            .as_deref()
            .unwrap_or("CAST(NULL AS VARCHAR2(128))");
        let mut lock = connection
            .statement(&format!(
                "SELECT {},{},{} FROM {} WHERE {}=:source_id FOR UPDATE SKIP LOCKED",
                self.body, self.timestamp, alias, self.table, self.id,
            ))
            .lob_locator()
            .prefetch_rows(0)
            .fetch_array_size(1)
            .build()?;
        let mut delete = connection
            .statement(&format!(
                "DELETE FROM {} WHERE {}=:source_id",
                self.table, self.id,
            ))
            .build()?;
        let mut transferred = Vec::new();
        let mut retained = 0;
        for raw_id in &keys {
            let result = lock.query_row_as::<(Blob, DateTime<Utc>, Option<String>)>(&[raw_id]);
            let key = match optional(result)? {
                Some((body, timestamp, alias)) => {
                    self.admit(connection, raw_id, body, timestamp, alias.as_deref())?
                }
                None => None,
            };
            if let Some(key) = key {
                delete.execute(&[raw_id])?;
                if delete.row_count()? != 1 {
                    return Err(Error::Custody);
                }
                transferred.push(key);
            } else {
                retained += 1;
            }
        }
        Ok(Page {
            transferred,
            retained,
            next_after: keys.into_iter().last().map(Cursor),
        })
    }

    fn admit(
        &self,
        connection: &Connection,
        raw_id: &[u8],
        body: Blob,
        timestamp: DateTime<Utc>,
        alias: Option<&str>,
    ) -> Result<Option<DeliveryKey>, Error> {
        let Ok(id) = Uuid::from_slice(raw_id) else {
            return Ok(None);
        };
        if id.is_nil() {
            return Ok(None);
        }
        let decoder = match alias {
            None | Some("") => self.default,
            Some(alias) => self.types.get(alias).copied(),
        };
        let Some(decoder) = decoder else {
            return Ok(None);
        };
        let body = match read_blob(body) {
            Ok(body) => body,
            Err(Error::Custody) => return Ok(None),
            Err(error) => return Err(error),
        };
        let Some(envelope) = decoder(id, timestamp, &body) else {
            return Ok(None);
        };
        let key = DeliveryKey::new(&self.tenant, self.destination.clone(), id)?;
        let bytes = match encode(&key, &envelope) {
            Ok(bytes) => bytes,
            Err(Error::Wire(_)) => return Ok(None),
            Err(error) => return Err(error),
        };
        match insert(connection, &key, Lane::Incoming, &bytes) {
            Ok(_) => Ok(Some(key)),
            Err(Error::IdentityConflict) => Ok(None),
            Err(error) => Err(error),
        }
    }
}

fn identifier(value: &str) -> Result<String, Error> {
    if !(1..=128).contains(&value.len())
        || !value
            .bytes()
            .next()
            .is_some_and(|byte| byte.is_ascii_alphabetic())
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
    {
        return Err(Error::Invalid("invalid external table identifier"));
    }
    Ok(format!("\"{value}\""))
}

fn decode<M: WireMessage>(id: Uuid, timestamp: DateTime<Utc>, bytes: &[u8]) -> Option<Envelope> {
    let message = serde_json::from_slice::<M>(bytes).ok()?;
    Envelope::with_identity(id, timestamp, &message).ok()
}
