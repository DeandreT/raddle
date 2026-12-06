//! Native file-backed queues, separate from application envelope custody.

use std::fmt::Write;

use chrono::{DateTime, Utc};
use raddle::transport::{Transport, TransportError};
use raddle::wire::Envelope;

use crate::{Delivery, DeliveryKind, Error, Scope, Store};

mod registry;
pub use registry::{Registry, Tenant};
#[cfg(feature = "host")]
mod hosted;
#[cfg(feature = "host")]
pub use hosted::HostedReceiver;

/// The transport table prefix and queue name within a SQLite file.
#[derive(Clone, Debug)]
pub struct Queue {
    name: String,
    ready: String,
    scheduled: String,
}

/// A confirmed outbox publisher bound to one queue and file.
pub struct Publisher {
    queue: Queue,
    store: Store,
}

impl Queue {
    /// `main` uses the default namespace. Prefixes contain lowercase ASCII
    /// letters, digits, or underscores and do not affect envelope tables.
    pub fn new(prefix: &str, name: &str) -> Result<Self, Error> {
        if prefix.is_empty()
            || prefix.len() > 63
            || !prefix
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        {
            return Err(Error::Invalid("invalid native queue prefix"));
        }
        raddle::SubscriptionName::try_new(name)
            .map_err(|_| Error::Invalid("invalid native queue name"))?;
        // SQLite compares identifiers without case. Encode the name so even
        // case variants and names ending in `_scheduled` cannot alias tables.
        let mut stem = if prefix == "main" {
            String::from("raddle_native_queue_")
        } else {
            format!("{prefix}_raddle_native_queue_")
        };
        for byte in name.bytes() {
            let _ = write!(stem, "{byte:02x}");
        }
        Ok(Self {
            name: name.into(),
            ready: stem.clone(),
            scheduled: format!("{stem}_scheduled"),
        })
    }

    /// Adds tables and in-place indexes; existing rowids and backlog survive.
    pub async fn provision(&self, store: &Store) -> Result<(), Error> {
        let mut scope = store.begin().await?;
        for table in [&self.ready, &self.scheduled] {
            sqlx::query(&format!(
                "CREATE TABLE IF NOT EXISTS \"{table}\" (at INTEGER NOT NULL, envelope BLOB NOT NULL)"
            ))
            .execute(scope.connection()).await?;
            sqlx::query(&format!(
                "CREATE INDEX IF NOT EXISTS \"{table}_time\" ON \"{table}\" (at)"
            ))
            .execute(scope.connection())
            .await?;
        }
        scope.commit(Utc::now()).await
    }

    /// Binds a `Transport` for the confirmed outbox worker in the chosen file.
    pub fn publisher(&self, store: Store) -> Publisher {
        Publisher {
            queue: self.clone(),
            store,
        }
    }

    /// Confirms only after a ready send commits.
    pub async fn send(&self, store: &Store, envelope: &Envelope) -> Result<(), Error> {
        self.send_batch(store, std::slice::from_ref(envelope)).await
    }

    /// Confirms a bounded batch with one shared queue timestamp.
    pub async fn send_batch(&self, store: &Store, envelopes: &[Envelope]) -> Result<(), Error> {
        self.insert(store, &self.ready, envelopes, Utc::now()).await
    }

    /// Books a scheduled delivery, separate from application scheduled work.
    pub async fn schedule(
        &self,
        store: &Store,
        envelope: &Envelope,
        due: DateTime<Utc>,
    ) -> Result<(), Error> {
        self.insert(store, &self.scheduled, std::slice::from_ref(envelope), due)
            .await
    }

    /// Moves a bounded page to the inbox in this file. The caller supplies
    /// the authorized tenant and source. Failure rolls back the entire poll.
    pub async fn poll_into(
        &self,
        store: &Store,
        source: &str,
        tenant: &str,
        destination: &str,
        now: DateTime<Utc>,
        limit: u32,
    ) -> Result<usize, Error> {
        let mut scope = store.begin().await?;
        let delivery = Delivery::new(DeliveryKind::Local, destination, now);
        let envelopes = self.drain(&mut scope, now, limit).await?;
        for envelope in &envelopes {
            scope
                .stage_received(source, tenant, envelope, std::slice::from_ref(&delivery))
                .await?;
        }
        scope.commit(now).await?;
        Ok(envelopes.len())
    }

    /// Polls without an inbox. The returned messages have been removed and
    /// the caller may lose them if it crashes before handling them.
    pub async fn poll_buffered(
        &self,
        store: &Store,
        now: DateTime<Utc>,
        limit: u32,
    ) -> Result<Vec<Envelope>, Error> {
        let mut scope = store.begin().await?;
        let envelopes = self.drain(&mut scope, now, limit).await?;
        scope.commit(now).await?;
        Ok(envelopes)
    }

    /// Purges only this prefix and queue's ready and scheduled messages.
    pub async fn purge(&self, store: &Store) -> Result<u64, Error> {
        let mut scope = store.begin().await?;
        let mut count = 0;
        for table in [&self.ready, &self.scheduled] {
            count += sqlx::query(&format!("DELETE FROM \"{table}\""))
                .execute(scope.connection())
                .await?
                .rows_affected();
        }
        scope.commit(Utc::now()).await?;
        Ok(count)
    }

    async fn insert(
        &self,
        store: &Store,
        table: &str,
        envelopes: &[Envelope],
        time: DateTime<Utc>,
    ) -> Result<(), Error> {
        if envelopes.is_empty() || envelopes.len() > 256 {
            return Err(Error::Invalid("invalid native queue batch size"));
        }
        let mut scope = store.begin().await?;
        let insert = format!("INSERT INTO \"{table}\" (at, envelope) VALUES (?, ?)");
        for envelope in envelopes {
            envelope.validate(Default::default())?;
            sqlx::query(&insert)
                .bind(time.timestamp_millis())
                .bind(envelope.to_vec()?)
                .execute(scope.connection())
                .await?;
        }
        scope.commit(time).await
    }

    async fn drain(
        &self,
        scope: &mut Scope<'_>,
        now: DateTime<Utc>,
        limit: u32,
    ) -> Result<Vec<Envelope>, Error> {
        if !(1..=256).contains(&limit) {
            return Err(Error::Invalid("invalid native queue batch size"));
        }
        let ready = &self.ready;
        let scheduled = &self.scheduled;
        let now = now.timestamp_millis();
        let limit = i64::from(limit);
        let due = sqlx::query_as::<_, (i64, Vec<u8>)>(&format!(
            "SELECT rowid, envelope FROM \"{scheduled}\" WHERE at <= ? ORDER BY at, rowid LIMIT ?"
        ))
        .bind(now)
        .bind(limit)
        .fetch_all(scope.connection())
        .await?;
        for (rowid, bytes) in due {
            sqlx::query(&format!(
                "INSERT INTO \"{ready}\" (at, envelope) VALUES (?, ?)"
            ))
            .bind(now)
            .bind(bytes)
            .execute(scope.connection())
            .await?;
            sqlx::query(&format!("DELETE FROM \"{scheduled}\" WHERE rowid=?"))
                .bind(rowid)
                .execute(scope.connection())
                .await?;
        }
        let rows = sqlx::query_as::<_, (i64, Vec<u8>)>(&format!(
            "SELECT rowid, envelope FROM \"{ready}\" ORDER BY at, rowid LIMIT ?"
        ))
        .bind(limit)
        .fetch_all(scope.connection())
        .await?;
        let mut envelopes = Vec::with_capacity(rows.len());
        for (rowid, bytes) in rows {
            envelopes.push(Envelope::from_slice(&bytes, Default::default())?);
            sqlx::query(&format!("DELETE FROM \"{ready}\" WHERE rowid=?"))
                .bind(rowid)
                .execute(scope.connection())
                .await?;
        }
        Ok(envelopes)
    }
}

impl Transport for Publisher {
    async fn publish(&self, destination: &str, envelope: &Envelope) -> Result<(), TransportError> {
        if destination != self.queue.name {
            return Err(TransportError::Rejected);
        }
        self.queue
            .send(&self.store, envelope)
            .await
            .map_err(|error| match error {
                Error::Wire(_) => TransportError::Rejected,
                _ => TransportError::Transient,
            })
    }
}
