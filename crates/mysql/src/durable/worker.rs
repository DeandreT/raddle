use std::{collections::HashMap, future::Future, pin::Pin, time::Duration};

use raddle::wire::{Codecs, Envelope, EnvelopeLimits, WireMessage};
use sqlx::{Connection, MySqlConnection, Row};
use uuid::Uuid;

use super::{Error, source_id};
use crate::{
    Store,
    external_tables::bounded,
    outbox::{self, NativeQueue},
};

/// A failure returned by a typed handler.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum HandlerFailure {
    /// Roll back business writes and dead-letter the canonical envelope.
    #[error("handler rejected the delivery")]
    Reject,
    /// Roll back and leave the delivery ready. The database error is propagated.
    #[error("handler database operation failed")]
    Database(#[from] sqlx::Error),
    /// Roll back and leave the input ready when outgoing staging fails.
    #[error("handler outbox staging failed")]
    Outbox(#[from] outbox::Error),
}

/// The application view of the transaction and trusted delivery binding.
pub struct Scope<'a> {
    connection: &'a mut MySqlConnection,
    envelope: &'a Envelope,
    tenant: &'a str,
    native_destination: Option<&'a str>,
    staging_failed: &'a mut bool,
    pub(super) saga_id: Option<Uuid>,
}

impl Scope<'_> {
    pub(super) fn reborrow(&mut self) -> Scope<'_> {
        Scope {
            connection: self.connection,
            envelope: self.envelope,
            tenant: self.tenant,
            native_destination: self.native_destination,
            staging_failed: self.staging_failed,
            saga_id: self.saga_id,
        }
    }

    /// The transaction-bound connection for reads and writes against InnoDB.
    ///
    /// A handler must not issue transaction control, DDL or any statement
    /// that implicitly commits. Network and other nontransactional effects
    /// are outside the custody guarantee.
    pub fn connection(&mut self) -> &mut MySqlConnection {
        self.connection
    }

    /// Stages an envelope for a provisioned native destination in
    /// the configured tenant. Staging shares the handler's transaction and
    /// commits with successful input settlement. Native handoff runs separately.
    ///
    /// A saga's current identity supplies a missing `saga-id` header. Use a
    /// trusted destination alias. Failed or cancelled staging prevents
    /// successful settlement even if the handler catches the error.
    pub async fn stage_native(
        &mut self,
        destination: &str,
        envelope: &Envelope,
    ) -> Result<(), HandlerFailure> {
        let inherited;
        let envelope = match self.saga_id {
            Some(id)
                if envelope
                    .headers()
                    .get(super::saga::SAGA_ID_HEADER)
                    .is_none_or(String::is_empty) =>
            {
                inherited = envelope
                    .clone()
                    .with_header(super::saga::SAGA_ID_HEADER.into(), id.to_string())
                    .map_err(|error| {
                        *self.staging_failed = true;
                        outbox::Error::from(error)
                    })?;
                &inherited
            }
            _ => envelope,
        };
        outbox::stage_native(
            self.connection,
            self.staging_failed,
            self.tenant,
            destination,
            envelope,
        )
        .await?;
        Ok(())
    }

    /// The original immutable envelope, including its logical identity.
    pub fn envelope(&self) -> &Envelope {
        self.envelope
    }

    /// The application-configured tenant, independent of the envelope.
    pub fn tenant(&self) -> &str {
        self.tenant
    }

    /// The trusted native queue alias, when this handler was registered for one.
    pub fn native_destination(&self) -> Option<&str> {
        self.native_destination
    }
}

/// A handler future borrowing the current business transaction.
pub type HandlerFuture<'a> = Pin<Box<dyn Future<Output = Result<(), HandlerFailure>> + Send + 'a>>;

type Handler = Box<dyn for<'a> Fn(Scope<'a>) -> HandlerFuture<'a> + Send + Sync>;

/// The observation confirmed by a completed worker poll.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum Outcome {
    /// No ready row was available to lock in this binding.
    Idle,
    /// The application writes and completion committed.
    Completed(Uuid),
    /// A terminal failure committed after rolling back the application writes.
    DeadLettered(Uuid),
}

enum Binding {
    External(String),
    Native(String),
}

enum WorkKey<'a> {
    External(u64),
    Native(&'a str),
}

/// A one-at-a-time, caller-polled worker for one trusted inbox binding.
pub struct Worker {
    store: Store,
    tenant: String,
    binding: Binding,
    timeout: Duration,
    handlers: HashMap<&'static str, Handler>,
}

impl Worker {
    /// Selects one previously configured tenant/source binding and a whole-poll
    /// deadline. No tasks, connection acquisition or schema setup happen here.
    pub fn try_new(
        store: Store,
        tenant: &str,
        source: &str,
        timeout: Duration,
    ) -> Result<Self, Error> {
        if !bounded(tenant, 128) || !bounded(source, 128) {
            return Err(Error::Invalid("invalid worker binding"));
        }
        Self::new(store, tenant, Binding::External(source.into()), timeout)
    }

    /// Binds the same typed handler worker to a native queue's admitted inbox.
    /// Call [`NativeQueue::admit_once`] separately to move queued deliveries
    /// into that inbox before they are eligible for a handler.
    pub fn for_native_queue(queue: &NativeQueue, timeout: Duration) -> Result<Self, Error> {
        Self::new(
            queue.store.clone(),
            &queue.tenant,
            Binding::Native(queue.destination.clone()),
            timeout,
        )
    }

    fn new(store: Store, tenant: &str, binding: Binding, timeout: Duration) -> Result<Self, Error> {
        if !(Duration::from_millis(1)..=Duration::from_secs(60)).contains(&timeout) {
            return Err(Error::Invalid("invalid worker timeout"));
        }
        Ok(Self {
            store,
            tenant: tenant.into(),
            binding,
            timeout,
            handlers: HashMap::new(),
        })
    }

    /// Registers one typed message handler and its explicit upcasters. Each
    /// worker on the same inbox binding must register its complete contract set.
    pub fn handle<M, F>(&mut self, codecs: Codecs, handler: F) -> Result<(), Error>
    where
        M: WireMessage,
        F: for<'a> Fn(M, Scope<'a>) -> HandlerFuture<'a> + Send + Sync + 'static,
    {
        if M::VERSION == 0
            || raddle::SubscriptionName::try_new(M::NAME).is_err()
            || self.handlers.contains_key(M::NAME)
        {
            return Err(Error::Invalid("invalid or duplicate inbox handler"));
        }
        self.handlers.insert(
            M::NAME,
            Box::new(move |scope| match codecs.decode::<M>(scope.envelope()) {
                Ok(message) => handler(message, scope),
                Err(_) => Box::pin(async { Err(HandlerFailure::Reject) }),
            }),
        );
        Ok(())
    }

    /// Locks at most one committed inbox row and runs its handler. The row lock
    /// is held through settlement. Dropped or timed-out polls close their
    /// connection; uncommitted work rolls back and can be claimed again.
    ///
    /// A timeout or database error does not confirm completion or rollback of
    /// an already submitted COMMIT. A later poll consults the durable state.
    pub async fn run_once(&self) -> Result<Outcome, Error> {
        if self.handlers.is_empty() {
            return Err(Error::Invalid("register at least one inbox handler"));
        }
        tokio::time::timeout(self.timeout, self.poll())
            .await
            .map_err(|_| Error::Timeout)?
    }

    async fn poll(&self) -> Result<Outcome, Error> {
        let mut connection = self.store.pool.acquire().await?;
        connection.close_on_drop();
        // InnoDB can roll back the whole transaction on a deadlock. If the
        // handler catches that error, its next DML must not auto-commit. Never
        // return this session setting (or its pending writes) to the pool.
        sqlx::query("SET SESSION autocommit=0")
            .execute(&mut *connection)
            .await?;
        let mut tx = connection.begin().await?;
        let limits = EnvelopeLimits::default();
        let binding = match &self.binding {
            Binding::External(source) => {
                let Some(source) = source_id(&mut tx, &self.tenant, source).await? else {
                    tx.rollback().await?;
                    return Ok(Outcome::Idle);
                };
                WorkKey::External(source)
            }
            Binding::Native(destination) => WorkKey::Native(destination),
        };
        let row = match binding {
            WorkKey::External(source) => sqlx::query(
                "SELECT input_id, CASE WHEN OCTET_LENGTH(envelope)<=? THEN envelope END AS envelope
                 FROM raddle_mysql_external_inbox
                 WHERE source_id=? AND work_state='ready'
                 ORDER BY input_id LIMIT 1 FOR UPDATE SKIP LOCKED",
            )
            .bind(limits.max_bytes as u64)
            .bind(source),
            WorkKey::Native(destination) => sqlx::query(
                "SELECT envelope_id AS input_id,
                        CASE WHEN OCTET_LENGTH(envelope)<=? THEN envelope END AS envelope
                 FROM raddle_mysql_native_queue_items
                 WHERE tenant=? AND destination=? AND work_state='ready'
                 ORDER BY envelope_id LIMIT 1 FOR UPDATE SKIP LOCKED",
            )
            .bind(limits.max_bytes as u64)
            .bind(self.tenant.as_bytes())
            .bind(destination.as_bytes()),
        }
        .fetch_optional(&mut *tx)
        .await?;
        let Some(row) = row else {
            tx.rollback().await?;
            return Ok(Outcome::Idle);
        };
        let key: &[u8] = row.try_get("input_id")?;
        let id = Uuid::from_slice(key).map_err(|_| Error::Conflict)?;
        let bytes: Option<&[u8]> = row.try_get("envelope")?;
        let envelope = bytes
            .and_then(|bytes| Envelope::from_slice(bytes, limits).ok())
            .filter(|envelope| envelope.id() == id);
        let native_destination = match binding {
            WorkKey::External(_) => None,
            WorkKey::Native(destination) => Some(destination),
        };
        let failure = self
            .execute(&mut tx, envelope.as_ref(), native_destination)
            .await?;
        let (state, outcome) = if failure.is_some() {
            ("dead", Outcome::DeadLettered(id))
        } else {
            ("completed", Outcome::Completed(id))
        };
        let result = match binding {
            WorkKey::External(source) => sqlx::query(
                "UPDATE raddle_mysql_external_inbox SET
                     work_state=?, failure_episode=failure_episode+?,
                     failed_at=CASE WHEN ? THEN UTC_TIMESTAMP(6) END, failure_code=?
                 WHERE source_id=? AND input_id=? AND work_state='ready'",
            )
            .bind(state)
            .bind(u8::from(failure.is_some()))
            .bind(failure.is_some())
            .bind(failure.map(str::as_bytes))
            .bind(source)
            .bind(key),
            WorkKey::Native(destination) => sqlx::query(
                "UPDATE raddle_mysql_native_queue_items SET
                     work_state=?, failed_at=CASE WHEN ? THEN UTC_TIMESTAMP(6) END, failure_code=?
                 WHERE tenant=? AND destination=? AND envelope_id=? AND work_state='ready'",
            )
            .bind(state)
            .bind(failure.is_some())
            .bind(failure.map(str::as_bytes))
            .bind(self.tenant.as_bytes())
            .bind(destination.as_bytes())
            .bind(key),
        }
        .execute(&mut *tx)
        .await?;
        if result.rows_affected() != 1 {
            return Err(Error::Conflict);
        }
        tx.commit().await?;
        Ok(outcome)
    }

    async fn execute(
        &self,
        tx: &mut MySqlConnection,
        envelope: Option<&Envelope>,
        native_destination: Option<&str>,
    ) -> Result<Option<&'static str>, Error> {
        let Some(envelope) = envelope else {
            return Ok(Some("invalid-envelope"));
        };
        let Some(handler) = self.handlers.get(envelope.contract()) else {
            return Ok(Some("unregistered-contract"));
        };
        // The outer transaction owns the inbox lock. Undo the business writes
        // without releasing that lock before writing the terminal disposition.
        let mut business = tx.begin().await?;
        let mut staging_failed = false;
        let decision = handler(Scope {
            connection: &mut business,
            envelope,
            tenant: &self.tenant,
            native_destination,
            staging_failed: &mut staging_failed,
            saga_id: None,
        })
        .await;
        match decision {
            Ok(()) if staging_failed => {
                business.rollback().await?;
                Err(outbox::Error::StagingFailed.into())
            }
            Ok(()) => {
                // SQLx releases the savepoint here. If InnoDB had already
                // rolled the transaction back, do not attempt settlement.
                business.commit().await?;
                Ok(None)
            }
            Err(error) => {
                business.rollback().await?;
                match error {
                    HandlerFailure::Reject => Ok(Some("handler-rejected")),
                    HandlerFailure::Database(error) => Err(error.into()),
                    HandlerFailure::Outbox(error) => Err(error.into()),
                }
            }
        }
    }
}
