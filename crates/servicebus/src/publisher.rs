use std::collections::HashMap;
#[cfg(feature = "wolverine-interop")]
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use azservicebus::{ServiceBusMessage, ServiceBusSender};
use azure_core::date::OffsetDateTime;
use raddle::transport::{Transport, TransportError};
use raddle::wire::Envelope;
#[cfg(feature = "wolverine-interop")]
use raddle_serialization::wolverine::WolverineEndpointBinding;
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::Error;
use crate::connection::SharedClient;

// Leave room for framing and properties within a Standard-tier 256 KiB message.
pub(crate) const MAX_BODY_BYTES: usize = 240 * 1024;

/// Per-endpoint serialized senders sharing a connection, without a global send lock.
pub struct Publisher {
    pub(crate) senders: HashMap<String, Mutex<ServiceBusSender>>,
    pub(crate) _connection: SharedClient,
    pub(crate) owner: Uuid,
}

/// A broker-confirmed schedule, cancellable through the publisher that created it.
pub struct ScheduledMessage {
    owner: Uuid,
    destination: String,
    pub(crate) sequence_number: i64,
}

impl Transport for Publisher {
    async fn publish(&self, destination: &str, envelope: &Envelope) -> Result<(), TransportError> {
        let sender = self.sender(destination)?;
        let message = make_message(envelope)?;
        Box::pin(sender.lock().await.send_message(message))
            .await
            .map_err(|_| TransportError::Transient)
    }
}

/// One-way Wolverine JSON transport for configured ordinary queue aliases.
#[cfg(feature = "wolverine-interop")]
pub struct WolverinePublisher {
    publisher: Arc<Publisher>,
    binding: Arc<WolverineEndpointBinding>,
}

#[cfg(feature = "wolverine-interop")]
impl WolverinePublisher {
    /// Reuse the publisher's configured senders with an explicit contract binding.
    pub fn new(publisher: Arc<Publisher>, binding: Arc<WolverineEndpointBinding>) -> Self {
        Self { publisher, binding }
    }
}

#[cfg(feature = "wolverine-interop")]
impl Transport for WolverinePublisher {
    async fn publish(&self, destination: &str, envelope: &Envelope) -> Result<(), TransportError> {
        self.publisher
            .publish_wolverine(destination, envelope, &self.binding)
            .await
    }
}

impl Publisher {
    /// Publishes raw Wolverine JSON to a configured ordinary queue route.
    ///
    /// Aliases and JSON validation come from `binding`. This uses ordinary
    /// broker-confirmed sends; canonical [`Transport::publish`] is unaffected.
    #[cfg(feature = "wolverine-interop")]
    pub async fn publish_wolverine(
        &self,
        destination: &str,
        envelope: &Envelope,
        binding: &WolverineEndpointBinding,
    ) -> Result<(), TransportError> {
        // An ordinary queue send cannot satisfy a native reply waiter.
        if [
            "raddle-reply-to",
            "raddle-request-token",
            "raddle-reply-mode",
        ]
        .iter()
        .any(|key| envelope.headers().contains_key(*key))
        {
            return Err(TransportError::Rejected);
        }
        let sender = self.sender(destination)?;
        let message =
            crate::wolverine::encode(envelope, binding).map_err(|_| TransportError::Rejected)?;
        Box::pin(sender.lock().await.send_message(message))
            .await
            .map_err(|_| TransportError::Transient)
    }

    #[cfg(feature = "postgres-recovery")]
    pub(crate) async fn publish_failed_original(
        &self,
        destination: &str,
        envelope: &Envelope,
        diagnostics: &crate::DeadLetterDiagnostics<'_>,
    ) -> Result<(), TransportError> {
        let sender = self.sender(destination)?;
        let mut message = make_message(envelope)?;
        // The failure queue is not a receiving session. Preserve the original
        // session metadata in the envelope without using it to route the copy.
        message
            .set_session_id(None)
            .map_err(|_| TransportError::Rejected)?;
        let properties = message.application_properties_mut().get_or_insert_default();
        for (key, value) in diagnostics.properties() {
            properties.insert(key, value.into());
        }
        Box::pin(sender.lock().await.send_message(message))
            .await
            .map_err(|_| TransportError::Transient)
    }

    /// Publishes a message for native broker delivery at or after `enqueue_at`.
    ///
    /// The broker owns the schedule after accepting it, independently of the
    /// sender's lifetime. A failure or dropped future may leave an accepted
    /// schedule without a handle. If retrying, keep the same message identity;
    /// duplicate prevention depends on the entity's configuration.
    pub async fn schedule_at(
        &self,
        destination: &str,
        envelope: &Envelope,
        enqueue_at: SystemTime,
    ) -> Result<ScheduledMessage, TransportError> {
        self.schedule_with_message_id(destination, envelope, enqueue_at, None)
            .await
    }

    pub(crate) async fn schedule_with_message_id(
        &self,
        destination: &str,
        envelope: &Envelope,
        enqueue_at: SystemTime,
        native_id: Option<String>,
    ) -> Result<ScheduledMessage, TransportError> {
        let sender = self.sender(destination)?;
        let nanos = enqueue_at
            .duration_since(UNIX_EPOCH)
            .map_err(|_| TransportError::Rejected)?
            .as_nanos();
        // The native annotation has millisecond precision. Round up so the
        // message cannot become eligible before the requested instant.
        let nanos = nanos.div_ceil(1_000_000) * 1_000_000;
        let nanos = i128::try_from(nanos).map_err(|_| TransportError::Rejected)?;
        let enqueue_at = OffsetDateTime::from_unix_timestamp_nanos(nanos)
            .map_err(|_| TransportError::Rejected)?;
        let mut message = make_message(envelope)?;
        if let Some(native_id) = native_id {
            message
                .set_message_id(native_id)
                .map_err(|_| TransportError::Rejected)?;
        }
        let sequences = Box::pin(sender.lock().await.schedule_messages([message], enqueue_at))
            .await
            .map_err(|_| TransportError::Transient)?;
        let [sequence_number] = sequences.as_slice() else {
            return Err(TransportError::Transient);
        };
        Ok(ScheduledMessage {
            owner: self.owner,
            destination: destination.into(),
            sequence_number: *sequence_number,
        })
    }

    /// Computes the requested broker enqueue time from the local UTC clock.
    ///
    /// Broker confirmation and uncertainty have the same meaning as in
    /// [`Self::schedule_at`].
    pub async fn schedule_after(
        &self,
        destination: &str,
        envelope: &Envelope,
        delay: Duration,
    ) -> Result<ScheduledMessage, TransportError> {
        let enqueue_at = SystemTime::now()
            .checked_add(delay)
            .ok_or(TransportError::Rejected)?;
        self.schedule_at(destination, envelope, enqueue_at).await
    }

    /// Requests broker cancellation through the route that scheduled the message.
    ///
    /// The handle must come from this publisher. A failure or dropped future
    /// leaves the outcome uncertain; cancellation cannot recall a delivery
    /// that the broker has already activated.
    pub async fn cancel_scheduled(
        &self,
        scheduled: &ScheduledMessage,
    ) -> Result<(), TransportError> {
        if scheduled.owner != self.owner {
            return Err(TransportError::Rejected);
        }
        let sender = self.sender(&scheduled.destination)?;
        Box::pin(
            sender
                .lock()
                .await
                .cancel_scheduled_message(scheduled.sequence_number),
        )
        .await
        .map_err(|_| TransportError::Transient)
    }

    fn sender(&self, destination: &str) -> Result<&Mutex<ServiceBusSender>, TransportError> {
        self.senders
            .get(destination)
            .ok_or(TransportError::Rejected)
    }

    /// Closes each sender and reports a failure after attempting all of them.
    pub async fn close(self) -> Result<(), Error> {
        let mut failed = false;
        for sender in self.senders.into_values() {
            failed |= sender.into_inner().dispose().await.is_err();
        }
        if failed { Err(Error::Service) } else { Ok(()) }
    }
}

fn make_message(envelope: &Envelope) -> Result<ServiceBusMessage, TransportError> {
    let bytes = envelope.to_vec().map_err(|_| TransportError::Rejected)?;
    if bytes.len() > MAX_BODY_BYTES {
        return Err(TransportError::Rejected);
    }
    let mut message = ServiceBusMessage::new(bytes);
    message
        .set_message_id(envelope.id().to_string())
        .map_err(|_| TransportError::Rejected)?;
    message.set_correlation_id(envelope.correlation_id().map(|id| id.to_string()));
    message.set_subject(Some(envelope.contract().to_owned()));
    message.set_content_type(Some("application/json".into()));
    if let Some(session) = envelope.headers().get("session-id") {
        message
            .set_session_id(Some(session.clone()))
            .map_err(|_| TransportError::Rejected)?;
    }
    Ok(message)
}
