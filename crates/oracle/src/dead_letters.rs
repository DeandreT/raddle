use chrono::{DateTime, NaiveDateTime, Utc};
use oracle::{Connection, sql_type::Blob};
use raddle::wire::Envelope;

use crate::{
    DeliveryKey, Error, Store, decode, envelope_blob, key_bytes, optional, read_blob, transaction,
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
        self.run(move |connection| {
            let mut statement = connection
                .statement(
                    "SELECT envelope, failure_code, failure_message,
                            CAST(SYS_EXTRACT_UTC(failed_at) AS TIMESTAMP(9))
                     FROM raddle_dead_letter
                     WHERE tenant_key=:1 AND destination_key=:2 AND message_id=:3
                     ORDER BY failed_at DESC, record_id DESC FETCH FIRST 1 ROW ONLY",
                )
                .lob_locator()
                .build()?;
            let [tenant, destination, id] = key_bytes(&key);
            optional(
                statement.query_row_as::<(Blob, String, String, NaiveDateTime)>(&[
                    &tenant,
                    &destination,
                    &id,
                ]),
            )?
            .map(|(blob, failure_code, failure_message, failed_at)| {
                Ok(DeadLetter {
                    envelope: decode(&key, &read_blob(blob)?)?,
                    key,
                    failure_code,
                    failure_message,
                    failed_at: failed_at.and_utc(),
                })
            })
            .transpose()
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
