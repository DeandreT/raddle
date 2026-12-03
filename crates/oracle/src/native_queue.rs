//! Explicit same-schema durable Oracle queue delivery.

use std::{io::Write, sync::Arc};

use oracle::{Connection, sql_type::Blob};
use raddle::{SubscriptionName, wire::Envelope};
use uuid::Uuid;

use crate::{
    DeliveryKey, Error, Lane, Store, decode, encode, insert, key_bytes, optional, read_blob,
    transaction, valid_tenant,
};

/// Custody before delivery to the application inbox.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QueueState {
    /// The sender committed staging; the queue worker has not moved it.
    Staged,
    /// The sender has given up custody to the durable queue.
    Ready,
}

impl QueueState {
    fn bind(self) -> &'static str {
        match self {
            Self::Staged => "S",
            Self::Ready => "Q",
        }
    }
}

/// A configured native queue for one trusted tenant and destination.
///
/// Both operations are caller-polled and move at most one row. No transport
/// publish or handler runs as part of either Oracle transaction.
#[derive(Clone)]
pub struct NativeQueue {
    store: Store,
    tenant: String,
    destination: SubscriptionName,
}

impl Store {
    /// Creates native queue storage in the same initialized application schema.
    ///
    /// Run once, before staging or polling. This DDL does not adopt an existing
    /// table or reinterpret any rows staged for remote delivery.
    pub async fn initialize_native_queue(&self) -> Result<(), Error> {
        self.run(|connection| {
            connection.execute(include_str!("../migrations/0003_native_queue.sql"), &[])?;
            Ok(())
        })
        .await
    }

    /// Registers an application-authorized native queue binding on this store.
    /// The alias is never used as a SQL identifier.
    pub fn native_queue(
        &self,
        tenant: impl Into<String>,
        destination: SubscriptionName,
    ) -> Result<NativeQueue, Error> {
        let tenant = tenant.into();
        if !valid_tenant(&tenant) {
            return Err(Error::Invalid("tenant must be 1 through 128 bytes"));
        }
        Ok(NativeQueue {
            store: self.clone(),
            tenant,
            destination,
        })
    }
}

impl NativeQueue {
    /// Moves one unlocked staged delivery into ready queue custody. The sender
    /// loses custody in the same commit that makes the item ready.
    pub async fn handoff_once(&self) -> Result<Option<DeliveryKey>, Error> {
        let queue = self.clone();
        self.store
            .run(move |connection| {
                transaction(connection, || {
                    let Some(key) = queue.lock_next(connection, QueueState::Staged)? else {
                        return Ok(None);
                    };
                    let [tenant, destination, id] = key_bytes(&key);
                    let changed = connection.execute(
                        "UPDATE raddle_native_queue SET queue_phase='Q', available_at=SYSTIMESTAMP
                         WHERE tenant_key=:1 AND destination_key=:2 AND message_id=:3 AND queue_phase='S'",
                        &[&tenant, &destination, &id],
                    )?;
                    if changed.row_count()? != 1 {
                        return Err(Error::Custody);
                    }
                    Ok(Some(key))
                })
            })
            .await
    }

    /// Moves one unlocked ready delivery from the queue into durable inbox
    /// custody. The handler is invoked separately with [`Store::handle`].
    ///
    /// An exact pending or handled inbox duplicate satisfies delivery. A content
    /// conflict rolls back queue removal and leaves the existing inbox intact.
    pub async fn receive_once(&self) -> Result<Option<DeliveryKey>, Error> {
        let queue = self.clone();
        self.store
            .run(move |connection| {
                transaction(connection, || {
                    let Some(key) = queue.lock_next(connection, QueueState::Ready)? else {
                        return Ok(None);
                    };
                    let bytes = fetch(connection, &key)?.ok_or(Error::Custody)?;
                    decode(&key, &bytes)?;
                    let [tenant, destination, id] = key_bytes(&key);
                    let removed = connection.execute(
                        "DELETE FROM raddle_native_queue
                         WHERE tenant_key=:1 AND destination_key=:2 AND message_id=:3 AND queue_phase='Q'",
                        &[&tenant, &destination, &id],
                    )?;
                    if removed.row_count()? != 1 {
                        return Err(Error::Custody);
                    }
                    insert(connection, &key, Lane::Incoming, &bytes)?;
                    Ok(Some(key))
                })
            })
            .await
    }

    /// Reads native custody for an exact UUID in this binding. If a move's
    /// commit outcome is unknown, also inspect [`Store::incoming_state`].
    pub async fn state(&self, id: Uuid) -> Result<Option<QueueState>, Error> {
        let key = DeliveryKey::new(&self.tenant, self.destination.clone(), id)?;
        self.store
            .run(move |connection| {
                let [tenant, destination, id] = key_bytes(&key);
                let phase = optional(connection.query_row_as::<String>(
                    "SELECT queue_phase FROM raddle_native_queue
                     WHERE tenant_key=:1 AND destination_key=:2 AND message_id=:3",
                    &[&tenant, &destination, &id],
                ))?;
                match phase.as_deref() {
                    None => Ok(None),
                    Some("S") => Ok(Some(QueueState::Staged)),
                    Some("Q") => Ok(Some(QueueState::Ready)),
                    _ => Err(Error::Custody),
                }
            })
            .await
    }

    pub(crate) fn stage(
        &self,
        connection: &Connection,
        store: &Store,
        tenant: &str,
        envelope: &Envelope,
    ) -> Result<DeliveryKey, Error> {
        if tenant != self.tenant || !Arc::ptr_eq(&store.connector, &self.store.connector) {
            return Err(Error::Invalid(
                "native queue belongs to a different store or tenant",
            ));
        }
        let key = DeliveryKey::new(tenant, self.destination.clone(), envelope.id())?;
        let bytes = encode(&key, envelope)?;
        let mut body = Blob::new(connection)?;
        body.write_all(&bytes).map_err(|_| Error::BlobIo)?;
        let [tenant, destination, id] = key_bytes(&key);
        let result = connection.execute(
            "INSERT INTO raddle_native_queue (tenant_key, destination_key, message_id, queue_phase, envelope)
             VALUES (:1, :2, :3, 'S', :4)",
            &[&tenant, &destination, &id, &body],
        );
        match result {
            Ok(_) => Ok(key),
            Err(error) if error.oci_code() == Some(1) => {
                if fetch(connection, &key)?.ok_or(Error::Custody)? != bytes {
                    return Err(Error::IdentityConflict);
                }
                Ok(key)
            }
            Err(error) => Err(error.into()),
        }
    }

    fn lock_next(
        &self,
        connection: &Connection,
        state: QueueState,
    ) -> Result<Option<DeliveryKey>, Error> {
        // Oracle forbids FETCH FIRST with FOR UPDATE. Bound the fetch itself,
        // so a poll locks just one row, including when the head is already locked.
        let mut statement = connection
            .statement(
                "SELECT message_id FROM raddle_native_queue
                 WHERE tenant_key=:1 AND destination_key=:2 AND queue_phase=:3
                 ORDER BY available_at, message_id FOR UPDATE SKIP LOCKED",
            )
            .prefetch_rows(0)
            .fetch_array_size(1)
            .build()?;
        let id = optional(statement.query_row_as::<Vec<u8>>(&[
            &self.tenant.as_bytes(),
            &self.destination.as_str().as_bytes(),
            &state.bind(),
        ]))?;
        id.map(|id| {
            let id = Uuid::from_slice(&id).map_err(|_| Error::Custody)?;
            DeliveryKey::new(&self.tenant, self.destination.clone(), id).map_err(|_| Error::Custody)
        })
        .transpose()
    }
}

fn fetch(connection: &Connection, key: &DeliveryKey) -> Result<Option<Vec<u8>>, Error> {
    let [tenant, destination, id] = key_bytes(key);
    let mut statement = connection
        .statement(
            "SELECT envelope FROM raddle_native_queue
             WHERE tenant_key=:1 AND destination_key=:2 AND message_id=:3",
        )
        .lob_locator()
        .build()?;
    optional(statement.query_row_as::<Blob>(&[&tenant, &destination, &id]))?
        .map(read_blob)
        .transpose()
}
