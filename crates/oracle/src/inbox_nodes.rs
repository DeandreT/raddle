use std::time::Duration;

use oracle::Connection;
use raddle::{SubscriptionName, wire::Envelope};
use uuid::Uuid;

use crate::{
    Admission, DeliveryKey, Error, Lane, Store, encode, inbox_state, insert, key_bytes, optional,
    transaction, valid_tenant,
};

/// A registered incarnation of an ordinary inbox receiver.
///
/// Dropping a handle does not change durable membership. A supervisor records
/// confirmed departure through [`Store::depart_inbox_node`]. An opt-in
/// heartbeating member can instead be removed by a live peer's expiry scan.
#[derive(Clone)]
pub struct InboxNode {
    store: Store,
    id: Uuid,
    heartbeat_ms: Option<i64>,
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
    /// This membership has no heartbeat deadline.
    pub async fn register_inbox_node(&self) -> Result<InboxNode, Error> {
        self.register_inbox_member(None).await
    }

    /// Enables database-clock heartbeat deadlines after ordinary ownership
    /// setup. Run once outside handler transactions. Existing members remain
    /// registered with no deadline.
    pub async fn initialize_inbox_heartbeats(&self) -> Result<(), Error> {
        self.run(|connection| {
            connection.execute(include_str!("../migrations/0013_inbox_heartbeat.sql"), &[])?;
            Ok(())
        })
        .await
    }

    /// Registers a new incarnation with an Oracle-clock membership deadline.
    ///
    /// The trusted host sets the lifetime and calls [`InboxNode::heartbeat`]
    /// before it expires. The lifetime must be between 1 ms and 2 h in whole
    /// milliseconds. Requires [`Store::initialize_inbox_heartbeats`].
    pub async fn register_heartbeating_inbox_node(
        &self,
        lifetime: Duration,
    ) -> Result<InboxNode, Error> {
        if !(Duration::from_millis(1)..=Duration::from_hours(2)).contains(&lifetime)
            || !lifetime.subsec_nanos().is_multiple_of(1_000_000)
        {
            return Err(Error::Invalid(
                "inbox heartbeat lifetime must be 1 ms to 2 h in whole milliseconds",
            ));
        }
        self.register_inbox_member(Some(lifetime.as_millis() as i64))
            .await
    }

    async fn register_inbox_member(&self, heartbeat_ms: Option<i64>) -> Result<InboxNode, Error> {
        let id = Uuid::new_v4();
        self.run(move |connection| {
            transaction(connection, || {
                let node = id.as_bytes().as_slice();
                if let Some(lifetime) = heartbeat_ms {
                    connection.execute(
                        "INSERT INTO raddle_inbox_nodes (node_id,heartbeat_until)
                         VALUES (:1,SYSTIMESTAMP+NUMTODSINTERVAL(:2/1000,'SECOND'))",
                        &[&node, &lifetime],
                    )?;
                } else {
                    connection.execute(
                        "INSERT INTO raddle_inbox_nodes (node_id) VALUES (:1)",
                        &[&node],
                    )?;
                }
                Ok(())
            })
        })
        .await?;
        Ok(InboxNode {
            store: self.clone(),
            id,
            heartbeat_ms,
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

    /// Extends this incarnation's deadline from the current Oracle clock.
    ///
    /// An expired incarnation cannot renew. Register a new incarnation
    /// instead; its former reservations remain subject to the recovery rule.
    pub async fn heartbeat(&self) -> Result<(), Error> {
        let lifetime = self
            .heartbeat_ms
            .ok_or(Error::Invalid("inbox node has no heartbeat deadline"))?;
        self.run_live(move |connection, node| {
            let updated = connection.execute(
                "UPDATE raddle_inbox_nodes SET heartbeat_until=SYSTIMESTAMP+NUMTODSINTERVAL(:1/1000,'SECOND')
                 WHERE node_id=:2 AND heartbeat_until>SYSTIMESTAMP",
                &[&lifetime, &node],
            )?.row_count()?;
            if updated != 1 {
                return Err(Error::InboxNodeDeparted);
            }
            Ok(())
        }).await
    }

    /// Removes at most one unlocked expired peer from this schema's registry.
    ///
    /// Only a live heartbeating member can run the scan. Manual members and
    /// peers with a current deadline stay registered. The transaction touches
    /// membership only; call [`InboxNode::recover_one`] separately to release
    /// a departed member's ordinary inbox reservation. No timer is started.
    pub async fn reap_expired_peer(&self) -> Result<Option<Uuid>, Error> {
        if self.heartbeat_ms.is_none() {
            return Err(Error::Invalid("inbox node has no heartbeat deadline"));
        }
        self.run_live(move |connection, node| {
            let mut statement = connection
                .statement(
                    "SELECT node_id FROM raddle_inbox_nodes
                 WHERE node_id<>:1 AND heartbeat_until<=SYSTIMESTAMP
                 ORDER BY heartbeat_until,node_id FOR UPDATE SKIP LOCKED",
                )
                .prefetch_rows(0)
                .fetch_array_size(1)
                .build()?;
            let Some(peer) = optional(statement.query_row_as::<Vec<u8>>(&[&node]))? else {
                return Ok(None);
            };
            drop(statement);
            let id = Uuid::from_slice(&peer).map_err(|_| Error::Custody)?;
            let removed = connection.execute(
                "DELETE FROM raddle_inbox_nodes WHERE node_id=:1 AND heartbeat_until<=SYSTIMESTAMP",
                &[&peer.as_slice()],
            )?.row_count()?;
            Ok((removed == 1).then_some(id))
        })
        .await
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
        let heartbeating = self.heartbeat_ms.is_some();
        self.store
            .run(move |connection| {
                transaction(connection, || {
                    let node = id.as_bytes().as_slice();
                    let sql = if heartbeating {
                        "SELECT 1 FROM raddle_inbox_nodes
                         WHERE node_id=:1 AND heartbeat_until>SYSTIMESTAMP FOR UPDATE NOWAIT"
                    } else {
                        "SELECT 1 FROM raddle_inbox_nodes WHERE node_id=:1 FOR UPDATE NOWAIT"
                    };
                    let registered = connection.query_row_as::<i64>(sql, &[&node]);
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
