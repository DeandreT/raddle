use oracle::Connection;
use raddle::{SubscriptionName, wire::Envelope};
use uuid::Uuid;

use crate::{
    Admission, DeliveryKey, Error, Lane, Store, encode, inbox_state, insert, key_bytes, optional,
    transaction, valid_tenant,
};

/// A registered incarnation of an ordinary inbox receiver.
///
/// Dropping a handle does not change durable membership. A supervisor must
/// record confirmed node departure through [`Store::depart_inbox_node`].
#[derive(Clone)]
pub struct InboxNode {
    store: Store,
    id: Uuid,
}

impl Store {
    /// Enables opt-in ordinary inbox ownership in an initialized schema.
    ///
    /// Run once outside handler transactions. Scheduling can be enabled before
    /// or after this setup. Oracle commits DDL individually; inspect the schema
    /// after an error. This method does not resume partial setup.
    pub async fn initialize_inbox_ownership(&self) -> Result<(), Error> {
        self.run(|connection| {
            let scheduled = has_custody_constraint(connection, "RADDLE_CUSTODY_SCHEDULE_CK")?;
            connection.execute(include_str!("../migrations/0009_inbox_nodes.sql"), &[])?;
            connection.execute(include_str!("../migrations/0010_inbox_owner.sql"), &[])?;
            connection.execute(
                include_str!("../migrations/0011_inbox_owned_state.sql"),
                &[],
            )?;
            if scheduled {
                connection.execute(include_str!("../migrations/0012_inbox_due_guard.sql"), &[])?;
                connection.execute(
                    "ALTER TABLE raddle_custody DROP CONSTRAINT raddle_custody_schedule_ck",
                    &[],
                )?;
            } else {
                connection.execute(
                    "ALTER TABLE raddle_custody DROP CONSTRAINT raddle_custody_state",
                    &[],
                )?;
            }
            Ok(())
        })
        .await
    }

    /// Registers a new incarnation in this Oracle schema's node registry.
    pub async fn register_inbox_node(&self) -> Result<InboxNode, Error> {
        let id = Uuid::new_v4();
        self.run(move |connection| {
            transaction(connection, || {
                connection.execute(
                    "INSERT INTO raddle_inbox_nodes (node_id) VALUES (:1)",
                    &[&id.as_bytes().as_slice()],
                )?;
                Ok(())
            })
        })
        .await?;
        Ok(InboxNode {
            store: self.clone(),
            id,
        })
    }

    /// Removes an incarnation whose departure has been confirmed by the caller.
    ///
    /// This is membership administration, not a heartbeat timeout. It does
    /// not release rows or invoke a handler. A live node must poll recovery
    /// separately. Keep management of node IDs within the trusted host.
    pub async fn depart_inbox_node(&self, id: Uuid) -> Result<bool, Error> {
        self.run(move |connection| {
            transaction(connection, || {
                let count = connection
                    .execute(
                        "DELETE FROM raddle_inbox_nodes WHERE node_id=:1",
                        &[&id.as_bytes().as_slice()],
                    )?
                    .row_count()?;
                Ok(count == 1)
            })
        })
        .await
    }

    /// Reads the persisted reservation for one already authorized inbox key.
    ///
    /// Requires opt-in ownership setup. `None` means there is no reservation
    /// for the key; use [`Store::incoming_state`] to distinguish other states.
    pub async fn incoming_owner(&self, key: DeliveryKey) -> Result<Option<Uuid>, Error> {
        self.run(move |connection| {
            let [tenant, destination, id] = key_bytes(&key);
            optional(connection.query_row_as::<Vec<u8>>(
                "SELECT inbox_owner FROM raddle_custody
                 WHERE tenant_key=:1 AND destination_key=:2 AND message_id=:3 AND lane='I' AND state='N'",
                &[&tenant, &destination, &id],
            ))?.map(|id| Uuid::from_slice(&id).map_err(|_| Error::Custody)).transpose()
        }).await
    }
}

impl InboxNode {
    /// The incarnation identity the trusted host can use to record departure.
    pub fn id(&self) -> Uuid {
        self.id
    }

    /// Commits incoming custody reserved for this live ordinary receiver.
    ///
    /// Duplicates have the same byte and identity rules as [`Store::admit`].
    /// Admission never transfers ownership of an existing delivery.
    pub async fn admit(&self, key: DeliveryKey, envelope: Envelope) -> Result<Admission, Error> {
        let bytes = encode(&key, &envelope)?;
        self.run_live(move |connection, node| {
            if let Some(state) = insert(connection, &key, Lane::Incoming, &bytes)? {
                return Ok(Admission::Duplicate(inbox_state(&state)?));
            }
            if set_reservation(connection, &key, node)? != 1 {
                return Err(Error::Custody);
            }
            Ok(Admission::Accepted)
        })
        .await
    }

    /// Hands one of this live node's own reservations to ordinary polling.
    ///
    /// The release commits before a worker can handle the row. The same
    /// binding and UUID are retained. Other nodes' reservations are untouched.
    pub async fn handoff(&self, key: DeliveryKey) -> Result<bool, Error> {
        self.run_live(move |connection, node| Ok(clear_reservation(connection, &key, node)? == 1))
            .await
    }

    /// Releases one unlocked ordinary reservation whose owner is no longer registered.
    ///
    /// Only this trusted tenant/destination is inspected. Membership is read
    /// in the same Oracle statement that selects the row. The live recovery
    /// node and selected reservation are locked until the release commits.
    /// A normal inbox worker handles the now-pending row in its own transaction.
    pub async fn recover_one(
        &self,
        tenant: impl Into<String>,
        destination: SubscriptionName,
    ) -> Result<Option<DeliveryKey>, Error> {
        let tenant = tenant.into();
        if !valid_tenant(&tenant) {
            return Err(Error::Invalid("tenant must be 1 through 128 bytes"));
        }
        self.run_live(move |connection, _| {
            let mut statement = connection
                .statement(
                    "SELECT c.message_id, c.inbox_owner FROM raddle_custody c
                 WHERE c.tenant_key=:1 AND c.destination_key=:2 AND c.lane='I' AND c.state='N'
                   AND NOT EXISTS (SELECT 1 FROM raddle_inbox_nodes n WHERE n.node_id=c.inbox_owner)
                 ORDER BY c.stored_at,c.message_id FOR UPDATE OF c.state SKIP LOCKED",
                )
                .prefetch_rows(0)
                .fetch_array_size(1)
                .build()?;
            let candidate = optional(statement.query_row_as::<(Vec<u8>, Vec<u8>)>(&[
                &tenant.as_bytes(),
                &destination.as_str().as_bytes(),
            ]))?;
            let Some((id, owner)) = candidate else {
                return Ok(None);
            };
            drop(statement);
            let id = Uuid::from_slice(&id).map_err(|_| Error::Custody)?;
            let key = DeliveryKey::new(tenant, destination, id).map_err(|_| Error::Custody)?;
            if clear_reservation(connection, &key, &owner)? != 1 {
                return Err(Error::Custody);
            }
            Ok(Some(key))
        })
        .await
    }

    async fn run_live<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&Connection, &[u8]) -> Result<T, Error> + Send + 'static,
    ) -> Result<T, Error> {
        let id = self.id;
        self.store
            .run(move |connection| {
                transaction(connection, || {
                    let node = id.as_bytes().as_slice();
                    let registered = connection.query_row_as::<i64>(
                        "SELECT 1 FROM raddle_inbox_nodes WHERE node_id=:1 FOR UPDATE NOWAIT",
                        &[&node],
                    );
                    if registered
                        .as_ref()
                        .is_err_and(|error| error.oci_code() == Some(54))
                    {
                        return Err(Error::Locked);
                    }
                    if optional(registered)?.is_none() {
                        return Err(Error::InboxNodeDeparted);
                    }
                    operation(connection, node)
                })
            })
            .await
    }
}

pub(crate) fn has_custody_constraint(connection: &Connection, name: &str) -> Result<bool, Error> {
    let count: i64 = connection.query_row_as(
        "SELECT COUNT(*) FROM user_constraints WHERE table_name='RADDLE_CUSTODY' AND constraint_name=:1",
        &[&name],
    )?;
    Ok(count == 1)
}

fn set_reservation(connection: &Connection, key: &DeliveryKey, node: &[u8]) -> Result<u64, Error> {
    let [tenant, destination, id] = key_bytes(key);
    Ok(connection
        .execute(
            "UPDATE raddle_custody SET state='N', inbox_owner=:1
         WHERE tenant_key=:2 AND destination_key=:3 AND message_id=:4 AND lane='I' AND state='P'",
            &[&node, &tenant, &destination, &id],
        )?
        .row_count()?)
}

fn clear_reservation(
    connection: &Connection,
    key: &DeliveryKey,
    node: &[u8],
) -> Result<u64, Error> {
    let [tenant, destination, id] = key_bytes(key);
    Ok(connection.execute(
        "UPDATE raddle_custody SET state='P', inbox_owner=NULL
         WHERE tenant_key=:1 AND destination_key=:2 AND message_id=:3 AND lane='I' AND state='N' AND inbox_owner=:4",
        &[&tenant, &destination, &id, &node],
    )?.row_count()?)
}
