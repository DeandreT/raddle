use raddle::wire::{Envelope, EnvelopeLimits};
use uuid::Uuid;

use crate::Store;

use super::{Error, validate_destination, validate_tenant};

/// One trusted, durable native queue in the same database as its outbox.
/// This handle starts no worker and does not provision storage on use.
pub struct NativeQueue {
    pub(crate) store: Store,
    pub(crate) tenant: String,
    pub(crate) destination: String,
}

impl Store {
    /// Binds a native queue to application-configured tenant and destination.
    /// The caller supplies trusted routing context independently of the message.
    pub fn native_queue(&self, tenant: &str, destination: &str) -> Result<NativeQueue, Error> {
        validate_tenant(tenant)?;
        validate_destination(destination)?;
        Ok(NativeQueue {
            store: self.clone(),
            tenant: tenant.into(),
            destination: destination.into(),
        })
    }
}

impl NativeQueue {
    /// Registers the binding after [`Store::migrate`]. Repeated provisioning is safe.
    pub async fn provision(&self) -> Result<(), Error> {
        sqlx::query(
            "INSERT INTO raddle_mysql_native_queues (tenant, destination)
             VALUES (?, ?) ON DUPLICATE KEY UPDATE destination=destination",
        )
        .bind(self.tenant.as_bytes())
        .bind(self.destination.as_bytes())
        .execute(&self.store.pool)
        .await?;
        Ok(())
    }

    /// Moves one due, unlocked native outbox row into this queue and completes
    /// the sender's row in the same transaction. `Some(id)` confirms committed
    /// queue custody, including an exact preexisting copy; `None` means idle.
    /// A conflicting copy leaves both rows unchanged. If the commit outcome is
    /// unknown, reconcile by identity using [`Self::received`].
    pub async fn handoff_once(&self) -> Result<Option<Uuid>, Error> {
        let mut tx = self.store.pool.begin().await?;
        let row: Option<(u64, Uuid)> = sqlx::query_as(
            "SELECT sequence_id, envelope_id FROM raddle_mysql_outbox
             WHERE tenant=? AND destination=? AND delivery='native' AND ready_at<=UTC_TIMESTAMP(6)
             ORDER BY ready_at, sequence_id LIMIT 1 FOR UPDATE SKIP LOCKED",
        )
        .bind(self.tenant.as_bytes())
        .bind(self.destination.as_bytes())
        .fetch_optional(&mut *tx)
        .await?;
        let Some((sequence, id)) = row else {
            tx.rollback().await?;
            return Ok(None);
        };

        sqlx::query(
            "INSERT INTO raddle_mysql_native_queue_items (tenant, destination, envelope_id, envelope)
             SELECT tenant, destination, envelope_id, envelope FROM raddle_mysql_outbox
             WHERE sequence_id=? ON DUPLICATE KEY UPDATE
                 raddle_mysql_native_queue_items.envelope_id=raddle_mysql_native_queue_items.envelope_id",
        )
        .bind(sequence)
        .execute(&mut *tx)
        .await?;
        let matching: Option<Uuid> = sqlx::query_scalar(
            "SELECT q.envelope_id FROM raddle_mysql_native_queue_items q
             JOIN raddle_mysql_outbox o USING (tenant, destination, envelope_id)
             WHERE o.sequence_id=? AND q.envelope=o.envelope",
        )
        .bind(sequence)
        .fetch_optional(&mut *tx)
        .await?;
        if matching.is_none() {
            return Err(Error::QueueConflict);
        }
        let deleted = sqlx::query("DELETE FROM raddle_mysql_outbox WHERE sequence_id=?")
            .bind(sequence)
            .execute(&mut *tx)
            .await?;
        if deleted.rows_affected() != 1 {
            return Err(Error::Settlement);
        }
        tx.commit().await?;
        Ok(Some(id))
    }

    /// Reads the original envelope in queue or inbox custody, including after settlement.
    /// Use [`Self::delivery_state`] to distinguish these phases.
    pub async fn received(&self, id: Uuid) -> Result<Option<Envelope>, Error> {
        let bytes: Option<Vec<u8>> = sqlx::query_scalar(
            "SELECT envelope FROM raddle_mysql_native_queue_items
             WHERE tenant=? AND destination=? AND envelope_id=?",
        )
        .bind(self.tenant.as_bytes())
        .bind(self.destination.as_bytes())
        .bind(id)
        .fetch_optional(&self.store.pool)
        .await?;
        bytes
            .map(|bytes| {
                Envelope::from_slice(&bytes, EnvelopeLimits::default()).map_err(Error::from)
            })
            .transpose()
    }
}
