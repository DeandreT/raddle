use chrono::{DateTime, FixedOffset, Utc};
use oracle::{Connection, sql_type::Blob};
use raddle::{SubscriptionName, wire::Envelope};
use uuid::Uuid;

use crate::{
    Admission, DeliveryKey, Error, InboxState, Store, encode, envelope_blob,
    inbox_nodes::has_custody_constraint, inbox_state, key_bytes, optional, read_blob, transaction,
    valid_tenant,
};

mod setup;

impl Store {
    /// Enables ordinary scheduled inbox custody in an initialized schema.
    /// Run outside business transactions, with one installer and no concurrent
    /// schema changes, before accepting bookings.
    ///
    /// Oracle commits each DDL independently. For an ordinary custody schema,
    /// a later call resumes a verified prefix after the failed attempt has
    /// ended. A complete layout is left unchanged and incompatible layouts are
    /// refused. For a node-owned schema, inspect any partial setup before
    /// proceeding; automatic recovery applies only to ordinary custody.
    pub async fn initialize_scheduled_incoming(&self) -> Result<(), Error> {
        self.run(|connection| {
            let node_ownership = has_custody_constraint(connection, "RADDLE_CUSTODY_OWNED_CK")?;
            if !node_ownership {
                return setup::initialize(connection);
            }
            connection.execute(include_str!("../migrations/0004_scheduled_due_at.sql"), &[])?;
            connection.execute(include_str!("../migrations/0012_inbox_due_guard.sql"), &[])?;
            Ok(())
        })
        .await
    }

    /// Books one ordinary incoming delivery at a supplied UTC instant. The row
    /// is durable, but stays ineligible until [`Store::promote_due_incoming`].
    ///
    /// The key shares immediate inbox identity. An identical booking with the
    /// same due time is a duplicate; a different due time while still scheduled
    /// or different bytes at any stage is an identity conflict. A duplicate
    /// already pending or handled remains in that state.
    pub async fn schedule_incoming(
        &self,
        key: DeliveryKey,
        envelope: Envelope,
        due_at: DateTime<Utc>,
    ) -> Result<Admission, Error> {
        let bytes = encode(&key, &envelope)?;
        self.run(move |connection| {
            transaction(connection, || {
                let body = envelope_blob(connection, &bytes)?;
                let [tenant, destination, id] = key_bytes(&key);
                let result = connection.execute(
                    "INSERT INTO raddle_custody
                        (tenant_key,destination_key,message_id,lane,state,envelope,scheduled_at)
                     VALUES (:1,:2,:3,'I','S',:4,:5)",
                    &[&tenant, &destination, &id, &body, &due_at],
                );
                match result {
                    Ok(_) => Ok(Admission::Accepted),
                    Err(error) if error.oci_code() == Some(1) => {
                        scheduled_duplicate(connection, &key, &bytes, due_at)
                    }
                    Err(error) => Err(error.into()),
                }
            })
        })
        .await
    }

    /// Reads the UTC due time for one still-scheduled delivery under the
    /// application-authorized key. Missing, promoted and handled rows return `None`.
    pub async fn scheduled_incoming_at(
        &self,
        key: DeliveryKey,
    ) -> Result<Option<DateTime<Utc>>, Error> {
        self.run(move |connection| {
            let [tenant, destination, id] = key_bytes(&key);
            optional(connection.query_row_as::<DateTime<FixedOffset>>(
                "SELECT scheduled_at FROM raddle_custody
                 WHERE tenant_key=:1 AND destination_key=:2 AND message_id=:3 AND lane='I' AND state='S'",
                &[&tenant, &destination, &id],
            ))
            .map(|due| due.map(|at| at.to_utc()))
        })
        .await
    }

    /// Removes one still-scheduled booking. `false` means no scheduled row
    /// matched the exact key, including when promotion has already committed.
    /// A successful cancel leaves no inbox row; a new explicit booking can reuse
    /// the key.
    pub async fn cancel_scheduled_incoming(&self, key: DeliveryKey) -> Result<bool, Error> {
        self.run(move |connection| {
            transaction(connection, || {
                let [tenant, destination, id] = key_bytes(&key);
                let changed = connection.execute(
                    "DELETE FROM raddle_custody
                     WHERE tenant_key=:1 AND destination_key=:2 AND message_id=:3 AND lane='I' AND state='S'",
                    &[&tenant, &destination, &id],
                )?;
                Ok(changed.row_count()? == 1)
            })
        })
        .await
    }

    /// Changes only the UTC due time of one still-scheduled booking. `false`
    /// means no scheduled row matched the exact key. A due booking can still
    /// be moved until promotion takes it out of scheduled custody.
    pub async fn reschedule_incoming(
        &self,
        key: DeliveryKey,
        due_at: DateTime<Utc>,
    ) -> Result<bool, Error> {
        self.run(move |connection| {
            transaction(connection, || {
                let [tenant, destination, id] = key_bytes(&key);
                let changed = connection.execute(
                    "UPDATE raddle_custody SET scheduled_at=:1
                     WHERE tenant_key=:2 AND destination_key=:3 AND message_id=:4 AND lane='I' AND state='S'",
                    &[&due_at, &tenant, &destination, &id],
                )?;
                Ok(changed.row_count()? == 1)
            })
        })
        .await
    }

    /// Promotes one due, unlocked booking for the authorized tenant and
    /// destination, using Oracle's clock. Earliest due bookings are preferred.
    ///
    /// Success commits pending inbox custody. The ordinary inbox worker can
    /// now find and lock it; this operation invokes no handler and assigns no
    /// long-lived owner. `None` means there was no unlocked due booking.
    pub async fn promote_due_incoming(
        &self,
        tenant: impl Into<String>,
        destination: SubscriptionName,
    ) -> Result<Option<DeliveryKey>, Error> {
        let tenant = tenant.into();
        if !valid_tenant(&tenant) {
            return Err(Error::Invalid("tenant must be 1 through 128 bytes"));
        }
        self.run(move |connection| {
            transaction(connection, || {
                let mut statement = connection
                    .statement(
                        "SELECT message_id FROM raddle_custody
                         WHERE tenant_key=:1 AND destination_key=:2 AND lane='I' AND state='S'
                           AND scheduled_at<=SYSTIMESTAMP
                         ORDER BY scheduled_at,message_id FOR UPDATE SKIP LOCKED",
                    )
                    .prefetch_rows(0)
                    .fetch_array_size(1)
                    .build()?;
                let id = optional(statement.query_row_as::<Vec<u8>>(&[
                    &tenant.as_bytes(),
                    &destination.as_str().as_bytes(),
                ]))?;
                drop(statement);
                let Some(id) = id else {
                    return Ok(None);
                };
                let id = Uuid::from_slice(&id).map_err(|_| Error::Custody)?;
                let key = DeliveryKey::new(tenant, destination, id).map_err(|_| Error::Custody)?;
                let [tenant, destination, id] = key_bytes(&key);
                let changed = connection.execute(
                    "UPDATE raddle_custody SET state='P', scheduled_at=NULL
                     WHERE tenant_key=:1 AND destination_key=:2 AND message_id=:3 AND lane='I'
                       AND state='S' AND scheduled_at<=SYSTIMESTAMP",
                    &[&tenant, &destination, &id],
                )?;
                Ok((changed.row_count()? == 1).then_some(key))
            })
        })
        .await
    }
}

fn scheduled_duplicate(
    connection: &Connection,
    key: &DeliveryKey,
    expected: &[u8],
    due_at: DateTime<Utc>,
) -> Result<Admission, Error> {
    let [tenant, destination, id] = key_bytes(key);
    let mut statement = connection
        .statement(
            "SELECT state,scheduled_at,envelope FROM raddle_custody
             WHERE tenant_key=:1 AND destination_key=:2 AND message_id=:3 AND lane='I'",
        )
        .lob_locator()
        .build()?;
    let (state, retained_due, body) = optional(statement.query_row_as::<(
        String,
        Option<DateTime<FixedOffset>>,
        Blob,
    )>(&[&tenant, &destination, &id]))?
    .ok_or(Error::Custody)?;
    let state = inbox_state(&state)?;
    if (state == InboxState::Scheduled && retained_due.map(|at| at.to_utc()) != Some(due_at))
        || read_blob(body)? != expected
    {
        return Err(Error::IdentityConflict);
    }
    Ok(Admission::Duplicate(state))
}
