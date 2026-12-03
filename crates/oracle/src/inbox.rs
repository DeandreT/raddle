//! Caller-polled dispatch for one registered inbox binding.

use std::sync::Arc;

use oracle::sql_type::Blob;
use raddle::{SubscriptionName, wire::Envelope};
use uuid::Uuid;

use crate::{DeliveryKey, Error, Scope, Store, optional, read_blob, transaction, valid_tenant};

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
        let store = self.store.clone();
        let tenant = self.tenant.clone();
        let destination = self.destination.clone();
        let handler = Arc::clone(&self.handler);
        self.store
            .run(move |connection| {
                transaction(connection, || {
                    // Bound the fetch, rather than adding FETCH FIRST to FOR UPDATE.
                    let mut statement = connection
                        .statement(
                            "SELECT message_id, envelope FROM raddle_custody
                             WHERE tenant_key=:1 AND destination_key=:2 AND lane='I' AND state='P'
                             ORDER BY stored_at, message_id FOR UPDATE SKIP LOCKED",
                        )
                        .prefetch_rows(0)
                        .fetch_array_size(1)
                        .lob_locator()
                        .build()?;
                    let row = optional(statement.query_row_as::<(Vec<u8>, Blob)>(&[
                        &tenant.as_bytes(),
                        &destination.as_str().as_bytes(),
                    ]))?;
                    let Some((id, body)) = row else {
                        return Ok(None);
                    };
                    let id = Uuid::from_slice(&id).map_err(|_| Error::Custody)?;
                    let key =
                        DeliveryKey::new(tenant, destination, id).map_err(|_| Error::Custody)?;
                    let bytes = read_blob(body)?;
                    drop(statement);
                    let result = store.apply_pending(connection, &key, &bytes, handler.as_ref())?;
                    Ok(Some((key, result)))
                })
            })
            .await
    }
}
