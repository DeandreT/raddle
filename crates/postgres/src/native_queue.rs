//! Native PostgreSQL queues, independently addressed from application custody.

use std::time::Duration;

use chrono::{DateTime, Utc};
use raddle::transport::{Transport, TransportError};
use raddle::wire::Envelope;
use sha2::{Digest, Sha256};
use sqlx::postgres::{PgConnectOptions, PgListener, PgPoolOptions};
use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

use crate::partitioned_inbox::Inbox;
use crate::{Delivery, DeliveryKind, Error, Scope, Store};

mod shards;
pub use shards::{AssignedShard, QueueShard, QueueShards, ShardPoll, ShardPublisher};

/// A queue name inside a transport schema. Application envelope tables live
/// in the schema selected by their own application store's connection.
#[derive(Clone, Debug)]
pub struct Queue {
    schema: String,
    name: String,
    ordering: Ordering,
    notify: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Ordering {
    Adopt,
    Legacy,
    Deterministic,
}

/// The backend connection mode of a notification URL.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NotificationSession {
    /// Direct connection or session-mode pooler; the backend remains pinned.
    Dedicated,
    /// Multiplexed or transaction/statement-pooled connections cannot LISTEN.
    Multiplexed,
}

/// An optional wake-up session. Notifications never acknowledge or carry work.
pub struct Wakeup {
    options: PgConnectOptions,
    channel: String,
    listener: Option<PgListener>,
}

/// A confirmed outbox publisher bound to one queue in one database.
pub struct Publisher {
    queue: Queue,
    pool: PgPool,
}

impl Queue {
    /// Creates ordered tables and adopts each existing table's layout.
    /// Polling does not require this handle to have provisioned the tables.
    pub fn new(schema: &str, name: &str) -> Result<Self, Error> {
        if schema.is_empty()
            || schema.len() > 63
            || !schema
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        {
            return Err(Error::Invalid("invalid native queue schema"));
        }
        raddle::SubscriptionName::try_new(name)
            .map_err(|_| Error::Invalid("invalid native queue name"))?;
        Ok(Self {
            schema: schema.into(),
            name: name.into(),
            ordering: Ordering::Adopt,
            notify: false,
        })
    }

    /// Enables stable ties. Run `provision` once before using this option on
    /// a legacy schema. Old ties receive distinct values in unspecified order.
    pub fn deterministic(mut self) -> Self {
        self.ordering = Ordering::Deterministic;
        self
    }

    /// Creates timestamp-only tables and ignores tie-breakers when polling.
    /// Existing columns and indexes are left intact.
    pub fn legacy_ordering(mut self) -> Self {
        self.ordering = Ordering::Legacy;
        self
    }

    /// Signals the queue after a ready send or promotion, at transaction commit.
    pub fn notify_on_ready(mut self) -> Self {
        self.notify = true;
        self
    }

    /// Provision transport tables and, if requested, add tie ordering in place.
    /// Concurrent setup of the same transport schema is serialized. Disabling
    /// deterministic ordering never drops its columns or indexes.
    pub async fn provision(&self, pool: &PgPool) -> Result<(), Error> {
        let mut tx = pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
            .bind(format!("raddle.native_queue:{}", self.schema))
            .execute(&mut *tx)
            .await?;
        sqlx::query(&format!("CREATE SCHEMA IF NOT EXISTS \"{}\"", self.schema))
            .execute(&mut *tx)
            .await?;
        for (table, time) in [(self.ready(), "enqueued_at"), (self.scheduled(), "due_at")] {
            if self.ordering != Ordering::Deterministic
                && sqlx::query_scalar::<_, bool>("SELECT pg_catalog.to_regclass($1) IS NOT NULL")
                    .bind(&table)
                    .fetch_one(&mut *tx)
                    .await?
            {
                continue;
            }
            let identity = if self.ordering == Ordering::Adopt {
                ", queue_order BIGINT GENERATED ALWAYS AS IDENTITY"
            } else {
                ""
            };
            sqlx::query(&format!(
                "CREATE TABLE IF NOT EXISTS {table} (
                    id UUID PRIMARY KEY, queue TEXT NOT NULL, {time} TIMESTAMPTZ NOT NULL,
                    envelope BYTEA NOT NULL{identity})"
            ))
            .execute(&mut *tx)
            .await?;
            sqlx::query(&format!(
                "CREATE INDEX IF NOT EXISTS raddle_native_{time} ON {table} (queue, {time})"
            ))
            .execute(&mut *tx)
            .await?;
            if self.ordering == Ordering::Deterministic {
                sqlx::query(&format!(
                    "ALTER TABLE {table} ADD COLUMN IF NOT EXISTS queue_order BIGINT GENERATED ALWAYS AS IDENTITY"
                ))
                .execute(&mut *tx)
                .await?;
            }
            if self.ordering != Ordering::Legacy {
                sqlx::query(&format!(
                    "CREATE INDEX IF NOT EXISTS raddle_native_{time}_order ON {table} (queue, {time}, queue_order)"
                ))
                .execute(&mut *tx)
                .await?;
            }
        }
        tx.commit().await?;
        Ok(())
    }

    /// Opens a separate notification connection without borrowing from the
    /// application's work pool. The URL must target this queue's database.
    pub async fn listen(&self, url: &str, session: NotificationSession) -> Result<Wakeup, Error> {
        if session == NotificationSession::Multiplexed {
            return Err(Error::Invalid(
                "native queue LISTEN requires a dedicated PostgreSQL session",
            ));
        }
        let mut wakeup = Wakeup {
            options: url.parse()?,
            channel: self.channel(),
            listener: None,
        };
        wakeup.connect().await?;
        Ok(wakeup)
    }

    /// Binds a `Transport` for the existing confirmed outbox worker. Each
    /// publisher accepts only its configured queue alias.
    pub fn publisher(&self, pool: PgPool) -> Publisher {
        Publisher {
            queue: self.clone(),
            pool,
        }
    }

    /// Confirms a direct send once the queue transaction commits.
    pub async fn send(&self, pool: &PgPool, envelope: &Envelope) -> Result<(), Error> {
        self.send_batch(pool, std::slice::from_ref(envelope)).await
    }

    /// Confirms a bounded batch in one transaction, with a shared queue timestamp.
    pub async fn send_batch(&self, pool: &PgPool, envelopes: &[Envelope]) -> Result<(), Error> {
        if envelopes.is_empty() || envelopes.len() > 256 {
            return Err(Error::Invalid("invalid native queue batch size"));
        }
        let mut tx = pool.begin().await?;
        for envelope in envelopes {
            self.insert(&mut tx, envelope, None).await?;
        }
        self.signal(&mut tx).await?;
        tx.commit().await?;
        Ok(())
    }

    /// Books a message in the scheduled table until a poll promotes it.
    pub async fn schedule(
        &self,
        pool: &PgPool,
        envelope: &Envelope,
        due: DateTime<Utc>,
    ) -> Result<(), Error> {
        let mut tx = pool.begin().await?;
        self.insert(&mut tx, envelope, Some(due)).await?;
        tx.commit().await?;
        Ok(())
    }

    /// Polls into the application's durable inbox. The queue schema must
    /// be in the same database as the application store. Source and tenant
    /// come from the listener configuration, never envelope headers.
    ///
    /// Queue deletion, promotion and admission share the inbox transaction.
    /// A failure (including capacity or an identity conflict) keeps custody.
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
        let accepted = self
            .stage_drained(&mut scope, source, tenant, &delivery, limit)
            .await?;
        scope.commit(now).await?;
        Ok(accepted)
    }

    /// Drains one queue into an opt-in partitioned app inbox in the same
    /// database. Retained duplicates settle the queue copy; genuine admission
    /// errors roll back queue removal and inbox writes together.
    pub async fn poll_into_partitioned(
        &self,
        inbox: &Inbox,
        tenant: &str,
        destination: &str,
        now: DateTime<Utc>,
        limit: u32,
    ) -> Result<usize, Error> {
        let mut scope = inbox.begin_admission().await?;
        let envelopes = self.drain(&mut scope, now, limit).await?;
        inbox
            .admit(&mut scope, tenant, destination, &envelopes, now, None)
            .await?;
        scope.commit(now).await?;
        Ok(envelopes.len())
    }

    /// Polls buffered work without an inbox. Once returned, work has been
    /// removed; a crash in the caller can lose those deliveries.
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

    /// Purges only this queue's ready and scheduled transport rows.
    pub async fn purge(&self, pool: &PgPool) -> Result<u64, Error> {
        let mut tx = pool.begin().await?;
        let mut count = 0;
        for table in [self.ready(), self.scheduled()] {
            count += sqlx::query(&format!("DELETE FROM {table} WHERE queue=$1"))
                .bind(&self.name)
                .execute(&mut *tx)
                .await?
                .rows_affected();
        }
        tx.commit().await?;
        Ok(count)
    }

    async fn stage_drained(
        &self,
        scope: &mut Scope<'_>,
        source: &str,
        tenant: &str,
        delivery: &Delivery,
        limit: u32,
    ) -> Result<usize, Error> {
        let envelopes = self.drain(scope, delivery.available_at, limit).await?;
        for envelope in &envelopes {
            scope
                .stage_received(source, tenant, envelope, std::slice::from_ref(delivery))
                .await?;
        }
        Ok(envelopes.len())
    }

    async fn insert(
        &self,
        connection: &mut PgConnection,
        envelope: &Envelope,
        due: Option<DateTime<Utc>>,
    ) -> Result<(), Error> {
        envelope.validate(Default::default())?;
        let bytes = envelope.to_vec()?;
        if let Some(due) = due {
            sqlx::query(&format!(
                "INSERT INTO {} (id, queue, due_at, envelope) VALUES ($1, $2, $3, $4)",
                self.scheduled(),
            ))
            .bind(Uuid::new_v4())
            .bind(&self.name)
            .bind(due)
            .bind(bytes)
            .execute(connection)
            .await?;
        } else {
            sqlx::query(&format!(
                "INSERT INTO {} (id, queue, enqueued_at, envelope) VALUES ($1, $2, now(), $3)",
                self.ready(),
            ))
            .bind(Uuid::new_v4())
            .bind(&self.name)
            .bind(bytes)
            .execute(connection)
            .await?;
        }
        Ok(())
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
        let ready = self.ready();
        let scheduled = self.scheduled();
        // A repair can leave one legacy table beside a newly ordered one.
        // The polling handle need not have provisioned either table.
        let (ready_ordered, scheduled_ordered) = match self.ordering {
            Ordering::Legacy => (false, false),
            Ordering::Deterministic => (true, true),
            Ordering::Adopt => {
                sqlx::query_as::<_, (bool, bool)>(
                    "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
                                    WHERE attrelid=pg_catalog.to_regclass($1)
                                      AND attname='queue_order' AND NOT attisdropped),
                            EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
                                    WHERE attrelid=pg_catalog.to_regclass($2)
                                      AND attname='queue_order' AND NOT attisdropped)",
                )
                .bind(&ready)
                .bind(&scheduled)
                .fetch_one(scope.connection())
                .await?
            }
        };
        let tie = if scheduled_ordered {
            ", queue_order"
        } else {
            ""
        };
        let due = sqlx::query_as::<_, (Uuid, Vec<u8>)>(&format!(
            "SELECT id, envelope FROM {scheduled} WHERE queue=$1 AND due_at <= $2
             ORDER BY due_at{tie} LIMIT $3 FOR UPDATE SKIP LOCKED"
        ))
        .bind(&self.name)
        .bind(now)
        .bind(i64::from(limit))
        .fetch_all(scope.connection())
        .await?;
        for (id, bytes) in &due {
            sqlx::query(&format!(
                "INSERT INTO {ready} (id, queue, enqueued_at, envelope) VALUES ($1, $2, $3, $4)"
            ))
            .bind(id)
            .bind(&self.name)
            .bind(now)
            .bind(bytes)
            .execute(scope.connection())
            .await?;
            sqlx::query(&format!("DELETE FROM {scheduled} WHERE id=$1"))
                .bind(id)
                .execute(scope.connection())
                .await?;
        }
        if !due.is_empty() {
            self.signal(scope.connection()).await?;
        }
        let tie = if ready_ordered { ", queue_order" } else { "" };
        let rows = sqlx::query_as::<_, (Uuid, Vec<u8>)>(&format!(
            "SELECT id, envelope FROM {ready} WHERE queue=$1
             ORDER BY enqueued_at{tie} LIMIT $2 FOR UPDATE SKIP LOCKED"
        ))
        .bind(&self.name)
        .bind(i64::from(limit))
        .fetch_all(scope.connection())
        .await?;
        let mut envelopes = Vec::with_capacity(rows.len());
        for (id, bytes) in rows {
            envelopes.push(Envelope::from_slice(&bytes, Default::default())?);
            sqlx::query(&format!("DELETE FROM {ready} WHERE id=$1"))
                .bind(id)
                .execute(scope.connection())
                .await?;
        }
        Ok(envelopes)
    }

    fn ready(&self) -> String {
        format!("\"{}\".raddle_native_ready", self.schema)
    }

    fn scheduled(&self) -> String {
        format!("\"{}\".raddle_native_scheduled", self.schema)
    }

    fn channel(&self) -> String {
        let digest = format!(
            "{:x}",
            Sha256::digest(format!("{}\0{}", self.schema, self.name))
        );
        format!("raddle_q_{}", &digest[..48])
    }

    async fn signal(&self, connection: &mut PgConnection) -> Result<(), Error> {
        if self.notify {
            sqlx::query("SELECT pg_notify($1, '')")
                .bind(self.channel())
                .execute(connection)
                .await?;
        }
        Ok(())
    }
}

impl Wakeup {
    async fn connect(&mut self) -> Result<(), sqlx::Error> {
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect_lazy_with(self.options.clone());
        let mut listener = PgListener::connect_with(&pool).await?;
        listener.eager_reconnect(false);
        listener.listen(&self.channel).await?;
        self.listener = Some(listener);
        Ok(())
    }

    /// Waits at most one poll interval. Poll the queue on `false` too: timeout
    /// and lost backend sessions are both normal. The next call resubscribes
    /// after a disconnect; the caller can keep polling on database errors.
    pub async fn wait(&mut self, interval: Duration) -> Result<bool, Error> {
        let receive = async {
            if self.listener.is_none() {
                self.connect().await?;
            }
            let listener = self.listener.as_mut().ok_or(sqlx::Error::PoolClosed)?;
            listener.try_recv().await
        };
        match tokio::time::timeout(interval, receive).await {
            Ok(Ok(Some(_))) => Ok(true),
            Ok(Ok(None)) => {
                self.listener = None;
                Ok(false)
            }
            Ok(Err(error)) => {
                self.listener = None;
                Err(error.into())
            }
            Err(_) => Ok(false),
        }
    }
}

impl Transport for Publisher {
    async fn publish(&self, destination: &str, envelope: &Envelope) -> Result<(), TransportError> {
        if destination != self.queue.name {
            return Err(TransportError::Rejected);
        }
        self.queue
            .send(&self.pool, envelope)
            .await
            .map_err(|error| match error {
                Error::Wire(_) => TransportError::Rejected,
                _ => TransportError::Transient,
            })
    }
}
