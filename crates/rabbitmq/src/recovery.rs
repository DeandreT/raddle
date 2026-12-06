use std::time::Duration;

use tokio::time::timeout;

use crate::{Connection, Error, HeldMessage, Receiver};

/// Observable boundary of one RabbitMQ-to-storage recovery step.
#[derive(Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum RecoveryOutcome<E> {
    /// Durable custody was confirmed, and an individual ACK was sent.
    /// AMQP 0-9-1 does not return a separate consumer ACK confirmation.
    AcknowledgementSent,
    /// Recovery did not ACK. This receiver holds the delivery for another try.
    SinkError(E),
    /// Recovery did not ACK; the timed-out write may already have committed.
    SinkUnconfirmed,
    /// Custody was confirmed but ACK is uncertain. Close and reopen to recover.
    SettlementUnconfirmed,
    /// The channel invalidated the unsettled delivery. Close and reopen.
    DeliveryLost,
}

/// Single-prefetch consumer of an explicitly configured dead-letter queue.
pub struct DeadLetterRecovery {
    receiver: Receiver,
    operation_timeout: Duration,
    pending: Option<HeldMessage>,
    stored: bool,
}

impl Connection {
    /// Opens an existing queue explicitly selected by the caller for recovery.
    /// The application owns the tenant/queue binding and durable archive.
    pub async fn dead_letter_recovery(
        &self,
        queue: &str,
        operation_timeout: Duration,
    ) -> Result<DeadLetterRecovery, Error> {
        if !(Duration::from_millis(1)..=Duration::from_secs(30)).contains(&operation_timeout) {
            return Err(Error::Invalid("invalid recovery operation timeout"));
        }
        let receiver = timeout(operation_timeout, self.receiver(queue, 1))
            .await
            .map_err(|_| Error::Broker)??;
        Ok(DeadLetterRecovery {
            receiver,
            operation_timeout,
            pending: None,
            stored: false,
        })
    }
}

impl DeadLetterRecovery {
    /// Acquires at most one delivery. Return success from `persist` only once
    /// the original has durable, idempotent custody. A sink error or timeout
    /// retains the delivery for another attempt. The sink must safely accept a
    /// repeat after cancellation or reopening, scoped to the configured tenant
    /// and stable input identity. A fresh broker delivery can arrive after ACK
    /// was lost; never use a RabbitMQ delivery tag as its durable key.
    pub async fn recover_one<E>(
        &mut self,
        max_wait: Duration,
        persist: impl AsyncFnOnce(&HeldMessage) -> Result<(), E>,
    ) -> Result<Option<RecoveryOutcome<E>>, Error> {
        if self.pending.is_none() {
            self.pending = self.receiver.receive(max_wait).await?;
        }
        let Some(message) = &mut self.pending else {
            return Ok(None);
        };
        if !message.delivery.acker.usable() {
            return Ok(Some(if self.stored {
                RecoveryOutcome::SettlementUnconfirmed
            } else {
                RecoveryOutcome::DeliveryLost
            }));
        }
        if !self.stored {
            match timeout(self.operation_timeout, persist(message)).await {
                Ok(Ok(())) => self.stored = true,
                Ok(Err(error)) => return Ok(Some(RecoveryOutcome::SinkError(error))),
                Err(_) => return Ok(Some(RecoveryOutcome::SinkUnconfirmed)),
            }
        }
        if !matches!(
            timeout(self.operation_timeout, message.complete()).await,
            Ok(Ok(()))
        ) {
            return Ok(Some(RecoveryOutcome::SettlementUnconfirmed));
        }
        self.pending = None;
        self.stored = false;
        Ok(Some(RecoveryOutcome::AcknowledgementSent))
    }

    /// Closes the consumer and its channel, returning any unsettled delivery.
    pub async fn close(self) -> Result<(), Error> {
        timeout(self.operation_timeout, self.receiver.close())
            .await
            .map_err(|_| Error::Broker)?
    }
}
