//! Caller-polled dispatch for one registered inbox binding.

use std::sync::Arc;

use chrono::NaiveDateTime;
use oracle::sql_type::Blob;
use raddle::{SubscriptionName, wire::Envelope};
use uuid::Uuid;

use crate::{
    DeliveryKey, Error, Scope, Store, dead_letters::RejectedDelivery, optional, read_blob,
    transaction, valid_tenant,
};

/// Disposition for an explicit [`Error::Rejected`] from the registered handler.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailurePolicy {
    /// Roll back the handler and return its refusal, leaving the delivery pending.
    KeepPending,
    /// After a successful handler rollback, move the delivery to durable dead letters.
    DeadLetterRejected,
}

/// The result of polling with an explicit failure policy.
#[derive(Debug, PartialEq, Eq)]
pub enum PollOutcome<T> {
    /// No eligible unlocked row for this binding.
    Idle,
    /// The handler transaction committed.
    Handled(DeliveryKey, T),
    /// The handler rolled back and the separate dead-letter move committed.
    DeadLettered(DeliveryKey),
}

enum Attempt<T> {
    Idle,
    Handled(DeliveryKey, T),
    Rejected(RejectedDelivery),
}

/// A synchronous transaction handler registered for one trusted tenant and
/// destination. The worker starts no background tasks.
pub struct InboxWorker<F> {
    store: Store,
    tenant: String,
    destination: SubscriptionName,
    handler: Arc<F>,
}

impl<F, T> InboxWorker<F>
where
    F: Fn(&Envelope, &mut Scope<'_>) -> Result<T, Error> + Send + Sync + 'static,
    T: Send + 'static,
{
    /// Registers the binding's handler. Tenant and destination are chosen by the
    /// application, not by wire headers. The callback follows the same
    /// transaction contract as [`Store::handle`].
    pub fn new(
        store: Store,
        tenant: impl Into<String>,
        destination: SubscriptionName,
        handler: F,
    ) -> Result<Self, Error> {
        let tenant = tenant.into();
        if !valid_tenant(&tenant) {
            return Err(Error::Invalid("tenant must be 1 through 128 bytes"));
        }
        Ok(Self {
            store,
            tenant,
            destination,
            handler: Arc::new(handler),
        })
    }

    /// Locks one pending inbox row and invokes the registered handler once.
    /// `Some` reports committed business DML, outgoing staging and the handled
    /// marker. `None` means no pending unlocked row for this binding.
    ///
    /// A handler error rolls back, leaving the row pending for a later poll.
    /// There is no automatic retry or backoff. As with [`Store::handle`],
    /// dropping this future after dispatch does not cancel the blocking work.
    pub async fn run_once(&mut self) -> Result<Option<(DeliveryKey, T)>, Error> {
        match self.attempt(FailurePolicy::KeepPending).await? {
            Attempt::Idle => Ok(None),
            Attempt::Handled(key, value) => Ok(Some((key, value))),
            Attempt::Rejected(_) => Err(Error::Rejected),
        }
    }

    /// Uses the same registered handler and polling rules as [`Self::run_once`].
    ///
    /// With [`FailurePolicy::DeadLetterRejected`], initialize dead-letter storage
    /// first. Other errors still propagate. A successful rollback releases the
    /// handler's lock before settlement opens its own session and transaction.
    /// If another worker completes or removes the row in between, settlement
    /// reports [`Error::StaleInboxDelivery`] rather than moving other intake.
    /// Settlement errors include the attempted key in [`Error::DeadLetterMove`].
    ///
    /// Dropping the future can leave a rolled-back delivery pending if settlement
    /// has not started. Inspect the original key after an uncertain commit.
    pub async fn run_once_with_policy(
        &mut self,
        policy: FailurePolicy,
    ) -> Result<PollOutcome<T>, Error> {
        match self.attempt(policy).await? {
            Attempt::Idle => Ok(PollOutcome::Idle),
            Attempt::Handled(key, value) => Ok(PollOutcome::Handled(key, value)),
            Attempt::Rejected(rejected) => {
                let key = self.store.move_rejected(rejected).await?;
                Ok(PollOutcome::DeadLettered(key))
            }
        }
    }

    async fn attempt(&self, policy: FailurePolicy) -> Result<Attempt<T>, Error> {
        let store = self.store.clone();
        let tenant = self.tenant.clone();
        let destination = self.destination.clone();
        let handler = Arc::clone(&self.handler);
        self.store
            .run(move |connection| {
                let mut rejected = None;
                let result = transaction(connection, || {
                    // Bound the fetch, rather than adding FETCH FIRST to FOR UPDATE.
                    let mut statement = connection
                        .statement(
                            "SELECT message_id, envelope, ROWIDTOCHAR(ROWID),
                                    CAST(SYS_EXTRACT_UTC(stored_at) AS TIMESTAMP(9))
                             FROM raddle_custody
                             WHERE tenant_key=:1 AND destination_key=:2 AND lane='I' AND state='P'
                             ORDER BY stored_at, message_id FOR UPDATE SKIP LOCKED",
                        )
                        .prefetch_rows(0)
                        .fetch_array_size(1)
                        .lob_locator()
                        .build()?;
                    let row = optional(
                        statement.query_row_as::<(Vec<u8>, Blob, String, NaiveDateTime)>(&[
                            &tenant.as_bytes(),
                            &destination.as_str().as_bytes(),
                        ]),
                    )?;
                    let Some((id, body, row_id, stored_at)) = row else {
                        return Ok(Attempt::Idle);
                    };
                    let id = Uuid::from_slice(&id).map_err(|_| Error::Custody)?;
                    let key =
                        DeliveryKey::new(tenant, destination, id).map_err(|_| Error::Custody)?;
                    let bytes = read_blob(body)?;
                    drop(statement);
                    match store.apply_pending(connection, &key, &bytes, handler.as_ref()) {
                        Ok(value) => Ok(Attempt::Handled(key, value)),
                        Err(Error::Rejected) if policy == FailurePolicy::DeadLetterRejected => {
                            rejected = Some(RejectedDelivery {
                                key,
                                row_id,
                                stored_at,
                                bytes,
                            });
                            Err(Error::Rejected)
                        }
                        Err(error) => Err(error),
                    }
                });
                // A rollback failure replaces Rejected with RollbackUnknown.
                match (result, rejected) {
                    (Err(Error::Rejected), Some(delivery)) => Ok(Attempt::Rejected(delivery)),
                    (result, _) => result,
                }
            })
            .await
    }
}
