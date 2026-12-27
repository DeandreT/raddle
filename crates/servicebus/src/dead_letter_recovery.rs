use std::time::Duration;

use tokio::time::{self, Instant};

use crate::{Connection, Error, HeldMessage, Receiver, Source};

/// A Service Bus dead-letter transfer observed by the recovery driver.
#[derive(Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum RecoveryOutcome<E> {
    /// The sink confirmed durable custody and Service Bus confirmed completion.
    Recovered,
    /// The broker supplied no live lock. The sink was not called.
    LeaseLost,
    /// The sink returned an error. The driver did not attempt completion.
    SinkError(E),
    /// The lease ran out while waiting for the sink. Its commit may have taken effect.
    SinkUnconfirmed,
    /// The sink confirmed custody after the live lease ended. No completion was attempted.
    CommittedUnsettled,
    /// The sink confirmed custody, but the broker's completion was not confirmed.
    SettlementUnconfirmed,
}

/// Recovers one native dead letter at a time into an application-owned durable sink.
pub struct DeadLetterRecovery {
    receiver: Receiver,
    operation_timeout: Duration,
}

impl Connection {
    /// Opens a queue or subscription dead-letter subqueue without any prefetch.
    /// `operation_timeout` bounds opening, completing and closing the link.
    pub async fn dead_letter_recovery(
        &self,
        source: Source,
        operation_timeout: Duration,
    ) -> Result<DeadLetterRecovery, Error> {
        if !matches!(
            source,
            Source::DeadLetters(_) | Source::SubscriptionDeadLetters { .. }
        ) {
            return Err(Error::Invalid("recovery requires a dead-letter subqueue"));
        }
        self.open_recovery(source, operation_timeout).await
    }

    pub(crate) async fn open_recovery(
        &self,
        source: Source,
        operation_timeout: Duration,
    ) -> Result<DeadLetterRecovery, Error> {
        if !(Duration::from_millis(1)..=Duration::from_secs(30)).contains(&operation_timeout) {
            return Err(Error::Invalid("invalid recovery operation timeout"));
        }
        let mut receiver = time::timeout(operation_timeout, self.receiver(source, None, 0))
            .await
            .map_err(|_| Error::Service)??;
        receiver.use_single_attempts(operation_timeout)?;
        Ok(DeadLetterRecovery {
            receiver,
            operation_timeout,
        })
    }
}

impl DeadLetterRecovery {
    /// Waits for at most `max_wait` to acquire one dead letter; `None` means
    /// no delivery. Return `Ok(())` from `persist` only once custody is durable.
    ///
    /// The sink can read the original data body and failure metadata even when
    /// envelope decoding fails. It must be cancellation-safe and idempotent:
    /// sink timeout or caller cancellation may leave a commit, and a lost
    /// settlement response may leave the original eligible for redelivery.
    /// The driver does not renew the lock or retry a completion.
    pub async fn recover_one<E>(
        &mut self,
        max_wait: Duration,
        persist: impl AsyncFnOnce(&HeldMessage) -> Result<(), E>,
    ) -> Result<Option<RecoveryOutcome<E>>, Error> {
        let Some(mut message) = self.receiver.receive(1, max_wait).await?.pop() else {
            return Ok(None);
        };
        let Some(deadline) = message
            .lock_deadline()
            .filter(|time| *time > Instant::now())
        else {
            return Ok(Some(RecoveryOutcome::LeaseLost));
        };
        let outcome = match time::timeout_at(deadline, persist(&message)).await {
            Err(_) => RecoveryOutcome::SinkUnconfirmed,
            Ok(Err(error)) => RecoveryOutcome::SinkError(error),
            Ok(Ok(())) => {
                let now = Instant::now();
                if now >= deadline {
                    RecoveryOutcome::CommittedUnsettled
                } else {
                    let end = deadline.min(now + self.operation_timeout);
                    match time::timeout_at(end, self.receiver.complete(&mut message)).await {
                        Ok(Ok(())) if Instant::now() < end => RecoveryOutcome::Recovered,
                        _ => RecoveryOutcome::SettlementUnconfirmed,
                    }
                }
            }
        };
        Ok(Some(outcome))
    }

    /// Closes the receiving link within the configured operation timeout.
    pub async fn close(self) -> Result<(), Error> {
        time::timeout(self.operation_timeout, self.receiver.close())
            .await
            .map_err(|_| Error::Service)?
    }
}
