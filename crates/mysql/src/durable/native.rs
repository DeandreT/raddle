use std::time::Duration;

use uuid::Uuid;

use super::Error;
use crate::outbox::NativeQueue;

/// Committed custody and settlement of a native queue delivery.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum NativeDeliveryState {
    /// Sender handoff committed, but the listener has not admitted it.
    Queued,
    /// In the durable inbox and eligible for a handler claim.
    Ready,
    /// Successful transactional handler settlement has committed.
    Completed,
    /// Terminal refusal has committed; the original envelope is retained.
    DeadLettered,
}

impl NativeQueue {
    /// Stages ready work on the transaction that owns the incoming delivery.
    /// A matching copy is admitted if queued and otherwise keeps its state.
    #[cfg(feature = "wolverine-interop")]
    pub(crate) async fn stage_ready(
        connection: &mut sqlx::MySqlConnection,
        tenant: &str,
        destination: &str,
        envelope: &raddle::wire::Envelope,
    ) -> Result<(), crate::outbox::Error> {
        envelope.validate(raddle::wire::EnvelopeLimits::default())?;
        let bytes = envelope.to_vec()?;
        sqlx::query(
            "INSERT INTO raddle_mysql_native_queue_items
                 (tenant, destination, envelope_id, envelope, work_state)
             VALUES (?, ?, ?, ?, 'ready')
             ON DUPLICATE KEY UPDATE work_state = CASE
                 WHEN work_state='queued' AND envelope=VALUES(envelope) THEN 'ready'
                 ELSE work_state END",
        )
        .bind(tenant.as_bytes())
        .bind(destination.as_bytes())
        .bind(envelope.id())
        .bind(&bytes)
        .execute(&mut *connection)
        .await?;
        // Check the row locked by the upsert, even when it was a no-op.
        // A snapshot read here would also affect later rows in this batch.
        let matching: Option<Uuid> = sqlx::query_scalar(
            "SELECT envelope_id FROM raddle_mysql_native_queue_items
             WHERE tenant=? AND destination=? AND envelope_id=? AND envelope=?
             FOR UPDATE",
        )
        .bind(tenant.as_bytes())
        .bind(destination.as_bytes())
        .bind(envelope.id())
        .bind(bytes)
        .fetch_optional(connection)
        .await?;
        if matching.is_none() {
            return Err(crate::outbox::Error::QueueConflict);
        }
        Ok(())
    }

    /// Admits one unlocked message to the durable inbox. It leaves the queue's
    /// eligible set at commit, but the same physical row retains its identity
    /// and bytes for deduplication. This boundary does not call the handler.
    /// A commit error does not establish the result; a later poll reads the
    /// persisted state, so a committed admission needs no in-memory handoff.
    pub async fn admit_once(&self) -> Result<Option<Uuid>, Error> {
        tokio::time::timeout(Duration::from_secs(30), async {
            let mut tx = self.store.pool.begin().await?;
            let id: Option<Uuid> = sqlx::query_scalar(
                "SELECT envelope_id FROM raddle_mysql_native_queue_items
                 WHERE tenant=? AND destination=? AND work_state='queued'
                 ORDER BY envelope_id LIMIT 1 FOR UPDATE SKIP LOCKED",
            )
            .bind(self.tenant.as_bytes())
            .bind(self.destination.as_bytes())
            .fetch_optional(&mut *tx)
            .await?;
            let Some(id) = id else {
                tx.rollback().await?;
                return Ok(None);
            };
            let moved = sqlx::query(
                "UPDATE raddle_mysql_native_queue_items SET work_state='ready'
                 WHERE tenant=? AND destination=? AND envelope_id=? AND work_state='queued'",
            )
            .bind(self.tenant.as_bytes())
            .bind(self.destination.as_bytes())
            .bind(id)
            .execute(&mut *tx)
            .await?;
            if moved.rows_affected() != 1 {
                return Err(Error::Conflict);
            }
            tx.commit().await?;
            Ok(Some(id))
        })
        .await
        .map_err(|_| Error::Timeout)?
    }

    /// Reads committed state for this trusted tenant, destination and identity.
    /// A row locked by a handler remains `Ready` until settlement commits.
    pub async fn delivery_state(&self, id: Uuid) -> Result<Option<NativeDeliveryState>, Error> {
        let state: Option<String> = sqlx::query_scalar(
            "SELECT CAST(work_state AS CHAR) FROM raddle_mysql_native_queue_items
             WHERE tenant=? AND destination=? AND envelope_id=?",
        )
        .bind(self.tenant.as_bytes())
        .bind(self.destination.as_bytes())
        .bind(id)
        .fetch_optional(&self.store.pool)
        .await?;
        state
            .map(|state| match state.as_str() {
                "queued" => Ok(NativeDeliveryState::Queued),
                "ready" => Ok(NativeDeliveryState::Ready),
                "completed" => Ok(NativeDeliveryState::Completed),
                "dead" => Ok(NativeDeliveryState::DeadLettered),
                _ => Err(Error::Conflict),
            })
            .transpose()
    }
}
