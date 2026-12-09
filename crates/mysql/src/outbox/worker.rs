use std::time::Duration;

use raddle::{
    transport::{Transport, TransportError},
    wire::{Envelope, EnvelopeLimits},
};
use uuid::Uuid;

use crate::Store;

use super::{Error, validate_destination, validate_tenant};

/// Result of one scoped publication attempt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum Outcome {
    /// No due, unlocked remote message in the requested tenant and destination.
    Idle,
    /// The transport confirmed acceptance and local removal committed.
    Accepted(Uuid),
    /// No acceptance was confirmed. The unchanged envelope remains staged.
    Retained {
        /// Original envelope identity.
        id: Uuid,
        /// The transport's refusal or unconfirmed outcome.
        reason: TransportError,
    },
}

/// Caller-polled publisher of one configured tenant/destination pair at a time.
pub struct Worker<T> {
    store: Store,
    transport: T,
    send_timeout: Duration,
    retry_delay: Duration,
}

impl<T: Transport> Worker<T> {
    /// Both timing bounds are 1 ms to 60 s. No tasks start here. The caller
    /// chooses which bindings to poll and which confirmed transport to use.
    pub fn try_new(
        store: Store,
        transport: T,
        send_timeout: Duration,
        retry_delay: Duration,
    ) -> Result<Self, Error> {
        let bounds = Duration::from_millis(1)..=Duration::from_secs(60);
        if !bounds.contains(&send_timeout) || !bounds.contains(&retry_delay) {
            return Err(Error::Invalid("send timeout or retry delay"));
        }
        Ok(Self {
            store,
            transport,
            send_timeout,
            retry_delay,
        })
    }

    /// Claims one due remote message and holds its row lock through the bounded
    /// send and settlement. Only poll authorized tenant and destination pairs.
    /// The transport must resolve these configured values independently of the
    /// envelope. Other pollers can skip locked rows.
    ///
    /// Refusals and unconfirmed sends defer only this row. If acceptance
    /// precedes an unsuccessful or uncertain local settlement, another send
    /// can carry the same UUID; receiver deduplication may be needed.
    pub async fn run_once_for(&self, tenant: &str, destination: &str) -> Result<Outcome, Error> {
        validate_tenant(tenant)?;
        validate_destination(destination)?;
        let mut tx = self.store.pool.begin().await?;
        let row: Option<(u64, Vec<u8>)> = sqlx::query_as(
            "SELECT sequence_id, envelope FROM raddle_mysql_outbox
             WHERE tenant=? AND destination=? AND delivery='remote' AND ready_at<=UTC_TIMESTAMP(6)
             ORDER BY ready_at, sequence_id LIMIT 1 FOR UPDATE SKIP LOCKED",
        )
        .bind(tenant.as_bytes())
        .bind(destination.as_bytes())
        .fetch_optional(&mut *tx)
        .await?;
        let Some((sequence, bytes)) = row else {
            tx.rollback().await?;
            return Ok(Outcome::Idle);
        };
        let envelope = Envelope::from_slice(&bytes, EnvelopeLimits::default())?;
        let sent = tokio::time::timeout(
            self.send_timeout,
            self.transport
                .publish_scoped(destination, Some(tenant), &envelope),
        )
        .await
        .unwrap_or(Err(TransportError::Transient));

        let (changed, outcome) = match sent {
            Ok(()) => {
                let result = sqlx::query("DELETE FROM raddle_mysql_outbox WHERE sequence_id=?")
                    .bind(sequence)
                    .execute(&mut *tx)
                    .await?;
                (result, Outcome::Accepted(envelope.id()))
            }
            Err(reason) => {
                let result = sqlx::query(
                    "UPDATE raddle_mysql_outbox
                     SET ready_at=TIMESTAMPADD(MICROSECOND, ?, UTC_TIMESTAMP(6))
                     WHERE sequence_id=?",
                )
                .bind(self.retry_delay.as_micros() as i64)
                .bind(sequence)
                .execute(&mut *tx)
                .await?;
                (
                    result,
                    Outcome::Retained {
                        id: envelope.id(),
                        reason,
                    },
                )
            }
        };
        if changed.rows_affected() != 1 {
            return Err(Error::Settlement);
        }
        tx.commit().await?;
        Ok(outcome)
    }
}
