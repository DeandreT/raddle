use chrono::{DateTime, NaiveDateTime, Utc};
use oracle::{Connection, sql_type::Blob};
use raddle::wire::Envelope;

use crate::{
    DeliveryKey, Error, Lane, Store, decode, envelope_blob, insert, key_bytes, optional, read_blob,
    transaction,
};

/// A durably settled terminal failure for one incoming delivery.
#[derive(Debug)]
pub struct DeadLetter {
    /// The persisted tenant, destination and native UUID.
    pub key: DeliveryKey,
    /// The original Raddle envelope, without failure headers added to its bytes.
    pub envelope: Envelope,
    /// Stable classification of the handler failure.
    pub failure_code: String,
    /// Failure description without database details or credentials.
    pub failure_message: String,
    /// Oracle's UTC time at insertion into dead-letter storage.
    pub failed_at: DateTime<Utc>,
}

/// An exact persisted terminal record selected for management.
///
/// A later terminal failure can reuse the delivery key but has a different
/// record identity. Replaying this selection does not act on the later record.
#[derive(Debug)]
pub struct DeadLetterRecord {
    failure: DeadLetter,
    record_id: [u8; 16],
}

impl DeadLetterRecord {
    /// The original delivery and its terminal failure metadata.
    pub fn failure(&self) -> &DeadLetter {
        &self.failure
    }
}

pub(crate) struct RejectedDelivery {
    pub(crate) key: DeliveryKey,
    pub(crate) row_id: String,
    pub(crate) stored_at: NaiveDateTime,
    pub(crate) bytes: Vec<u8>,
}

impl Store {
    /// Creates the optional dead-letter table in this application schema.
    ///
    /// Run once outside handler transactions, after [`Store::initialize`].
    /// An existing table is an error; this does not alter the inbox table.
    pub async fn initialize_dead_letters(&self) -> Result<(), Error> {
        self.run(|connection| {
            connection.execute(include_str!("../migrations/0007_dead_letter.sql"), &[])?;
            Ok(())
        })
        .await
    }

    /// Reads the latest terminal record for the exact, already authorized key.
    ///
    /// The dead-letter table must have been initialized. Terminal settlement
    /// removes the inbox row; a later admission can create a new delivery with
    /// that key. A subsequent terminal move retains a separate failure record.
    pub async fn dead_letter(&self, key: DeliveryKey) -> Result<Option<DeadLetter>, Error> {
        Ok(self
            .dead_letter_record(key)
            .await?
            .map(|record| record.failure))
    }

    /// Selects the latest terminal record for an exact, already authorized key.
    ///
    /// Keep the returned selection to authorize and replay that specific record.
    pub async fn dead_letter_record(
        &self,
        key: DeliveryKey,
    ) -> Result<Option<DeadLetterRecord>, Error> {
        self.run(move |connection| {
            let mut statement = connection
                .statement(
                    "SELECT record_id, envelope, failure_code, failure_message,
                            CAST(SYS_EXTRACT_UTC(failed_at) AS TIMESTAMP(9))
                     FROM raddle_dead_letter
                     WHERE tenant_key=:1 AND destination_key=:2 AND message_id=:3
                     ORDER BY failed_at DESC, record_id DESC FETCH FIRST 1 ROW ONLY",
                )
                .lob_locator()
                .build()?;
            let [tenant, destination, id] = key_bytes(&key);
            optional(
                statement.query_row_as::<(Vec<u8>, Blob, String, String, NaiveDateTime)>(&[
                    &tenant,
                    &destination,
                    &id,
                ]),
            )?
            .map(|(id, blob, failure_code, failure_message, failed_at)| {
                Ok(DeadLetterRecord {
                    record_id: id.try_into().map_err(|_| Error::Custody)?,
                    failure: DeadLetter {
                        envelope: decode(&key, &read_blob(blob)?)?,
                        key,
                        failure_code,
                        failure_message,
                        failed_at: failed_at.and_utc(),
                    },
                })
            })
            .transpose()
        })
        .await
    }

    /// Creates the optional replay history table after [`Store::initialize_dead_letters`].
    ///
    /// Run once outside handler transactions. Performs no replay.
    pub async fn initialize_dead_letter_replay(&self) -> Result<(), Error> {
        self.run(|connection| {
            connection.execute(
                include_str!("../migrations/0008_dead_letter_history.sql"),
                &[],
            )?;
            Ok(())
        })
        .await
    }

    /// Moves one selected terminal record into the ordinary pending inbox.
    ///
    /// Authorize replay separately from reading a failure. In one transaction
    /// the store admits the persisted bytes, records replay history, and deletes
    /// the selected dead letter. The normal inbox worker handles it separately.
    /// Returns `false` for a missing selection or byte-identical incoming
    /// custody; different bytes under that incoming key return an identity
    /// conflict. Neither collision consumes the dead letter.
    pub async fn replay_dead_letter(&self, record: &DeadLetterRecord) -> Result<bool, Error> {
        let key = record.failure.key.clone();
        let record_id = record.record_id;
        self.run(move |connection| {
            transaction(connection, || replay_record(connection, &key, &record_id))
        })
        .await
    }

    // Only the worker calls this after the handler rollback reported success.
    pub(crate) async fn move_rejected(
        &self,
        rejected: RejectedDelivery,
    ) -> Result<DeliveryKey, Error> {
        let key = rejected.key.clone();
        self.run(move |connection| {
            transaction(connection, || {
                move_to_dead_letter(connection, &rejected)?;
                Ok(rejected.key)
            })
        })
        .await
        .map_err(|source| Error::DeadLetterMove {
            key,
            source: Box::new(source),
        })
    }
}

fn replay_record(
    connection: &Connection,
    key: &DeliveryKey,
    record_id: &[u8],
) -> Result<bool, Error> {
    let [tenant, destination, id] = key_bytes(key);
    let parameters: &[&dyn oracle::sql_type::ToSql] = &[&tenant, &destination, &id, &record_id];
    let mut statement = connection
        .statement(
            "SELECT envelope FROM raddle_dead_letter
             WHERE tenant_key=:1 AND destination_key=:2 AND message_id=:3 AND record_id=:4
             FOR UPDATE",
        )
        .lob_locator()
        .build()?;
    let Some(body) = optional(statement.query_row_as::<Blob>(parameters))? else {
        return Ok(false);
    };
    let bytes = read_blob(body)?;
    drop(statement);
    decode(key, &bytes)?;
    if insert(connection, key, Lane::Incoming, &bytes)?.is_some() {
        return Ok(false);
    }

    let recorded = connection
        .execute(
            "MERGE INTO raddle_dead_letter_history h
             USING (SELECT tenant_key, destination_key, message_id, failed_at
                    FROM raddle_dead_letter
                    WHERE tenant_key=:1 AND destination_key=:2 AND message_id=:3 AND record_id=:4) d
             ON (h.tenant_key=d.tenant_key AND h.destination_key=d.destination_key
                 AND h.message_id=d.message_id)
             WHEN MATCHED THEN UPDATE SET h.replay_count=h.replay_count+1,
                 h.first_failed_at=LEAST(h.first_failed_at,d.failed_at), h.last_replayed_at=SYSTIMESTAMP
             WHEN NOT MATCHED THEN INSERT
                 (tenant_key,destination_key,message_id,replay_count,first_failed_at,last_replayed_at)
                 VALUES (d.tenant_key,d.destination_key,d.message_id,1,d.failed_at,SYSTIMESTAMP)",
            parameters,
        )?
        .row_count()?;
    let removed = connection
        .execute(
            "DELETE FROM raddle_dead_letter
             WHERE tenant_key=:1 AND destination_key=:2 AND message_id=:3 AND record_id=:4",
            parameters,
        )?
        .row_count()?;
    if recorded != 1 || removed != 1 {
        return Err(Error::Custody);
    }
    Ok(true)
}

fn move_to_dead_letter(connection: &Connection, rejected: &RejectedDelivery) -> Result<(), Error> {
    let [tenant, destination, id] = key_bytes(&rejected.key);
    // The handler's rollback released its lock. Do not move a row a competing
    // handler has completed, or a fresh intake that reused the same key.
    let deleted = connection
        .execute(
            "DELETE FROM raddle_custody
             WHERE tenant_key=:1 AND destination_key=:2 AND message_id=:3 AND lane='I'
               AND state='P' AND ROWID=CHARTOROWID(:4)
               AND CAST(SYS_EXTRACT_UTC(stored_at) AS TIMESTAMP(9))=:5",
            &[
                &tenant,
                &destination,
                &id,
                &rejected.row_id,
                &rejected.stored_at,
            ],
        )?
        .row_count()?;
    if deleted != 1 {
        return Err(Error::StaleInboxDelivery);
    }

    let body = envelope_blob(connection, &rejected.bytes)?;
    connection.execute(
        "INSERT INTO raddle_dead_letter
            (tenant_key,destination_key,message_id,envelope,failure_code,failure_message)
         VALUES (:1,:2,:3,:4,:5,:6)",
        &[
            &tenant,
            &destination,
            &id,
            &body,
            &"rejected",
            &Error::Rejected.to_string(),
        ],
    )?;
    Ok(())
}
