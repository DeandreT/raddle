use std::sync::Arc;

use lapin::BasicProperties;
use lapin::options::{BasicAckOptions, BasicNackOptions};
use raddle::wire::{Envelope, WireError};

use crate::{Error, Route, native};

/// Explicit rejection semantics. Dead-lettering depends on the broker's queue policy.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum Requeue {
    /// Return to the queue for another consumer.
    Yes,
    /// Apply the configured dead-letter policy, or discard when none exists.
    No,
}

/// An unsettled broker delivery. Decode failures retain its settlement capability.
pub struct HeldMessage {
    pub(crate) delivery: lapin::message::Delivery,
    pub(crate) settled: bool,
    pub(crate) connection: Arc<lapin::Connection>,
    pub(crate) source_queue: Arc<str>,
    pub(crate) failure_route: Option<Route>,
}
impl HeldMessage {
    /// Validates the bounded raddle envelope.
    pub fn decode(&self) -> Result<Envelope, WireError> {
        Envelope::from_slice(&self.delivery.data, Default::default())
    }
    /// Returns the original bounded payload and native AMQP properties.
    /// Header claims cannot change the connection, tenant or source queue.
    pub fn native(&self) -> Result<(&[u8], &BasicProperties), WireError> {
        let body = &self.delivery.data;
        let properties = &self.delivery.properties;
        if !native::within_limits(body, properties) {
            return Err(WireError::Invalid("AMQP message exceeds native limits"));
        }
        Ok((body, properties))
    }
    /// Returns the original payload and native AMQP properties under the
    /// opt-in Wolverine interop header field budget (up to 64 fields, preserving
    /// the 64 KiB header and 1 MiB body limits).
    #[cfg(feature = "wolverine-interop")]
    pub fn native_interop(&self) -> Result<(&[u8], &BasicProperties), WireError> {
        let body = &self.delivery.data;
        let properties = &self.delivery.properties;
        if !native::within_interop_limits(body, properties) {
            return Err(WireError::Invalid(
                "AMQP message exceeds interop native limits",
            ));
        }
        Ok((body, properties))
    }
    /// Configured source queue name on which this delivery was consumed.
    #[cfg(feature = "wolverine-interop")]
    pub fn source_queue(&self) -> &str {
        &self.source_queue
    }
    /// Maps a foreign payload using native metadata, without settling it.
    pub fn decode_with(
        &self,
        mapper: impl FnOnce(&[u8], &BasicProperties) -> Result<Envelope, WireError>,
    ) -> Result<Envelope, WireError> {
        let (body, properties) = self.native()?;
        let envelope = mapper(body, properties)?;
        envelope.validate(Default::default())?;
        Ok(envelope)
    }
    /// Acknowledges only after the caller commits durable custody or effects.
    pub async fn complete(&mut self) -> Result<(), Error> {
        if self.settled {
            return Err(Error::Invalid("already settled"));
        }
        let sent = self
            .delivery
            .ack(BasicAckOptions::default())
            .await
            .map_err(|_| Error::Broker)?;
        if !sent {
            return Err(Error::Broker);
        }
        self.settled = true;
        Ok(())
    }
    /// Rejects using an explicit requeue policy. It does not promise a DLQ exists.
    pub async fn reject(&mut self, requeue: Requeue) -> Result<(), Error> {
        if self.settled || self.failure_route.is_some() {
            return Err(Error::Invalid("already settled"));
        }
        let sent = self
            .delivery
            .nack(BasicNackOptions {
                requeue: requeue == Requeue::Yes,
                ..Default::default()
            })
            .await
            .map_err(|_| Error::Broker)?;
        if !sent {
            return Err(Error::Broker);
        }
        self.settled = true;
        Ok(())
    }
}

/// Local failure details for a confirmed dead-letter copy.
pub struct DeadLetterFailure<'a> {
    /// Exception type known by the handler.
    pub exception_type: &'a str,
    /// Diagnostic message from the handler.
    pub message: &'a str,
    /// Stack text, truncated to 8,192 Unicode characters.
    pub stack: &'a str,
    /// Time of the failure as Unix milliseconds.
    pub failed_at_ms: i64,
    /// Number of attempts, including the failed one.
    pub attempts: u32,
}

/// Target copy was broker-confirmed; source settlement is separately observed.
pub struct DeadLetterReport {
    /// Result of sending the original's individual acknowledgement.
    pub source_settlement: Result<(), Error>,
}
