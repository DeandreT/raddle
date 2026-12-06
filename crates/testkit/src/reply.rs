use raddle::transport::{Transport, TransportError};
use raddle::wire::Envelope;
use tokio::sync::mpsc;
use uuid::Uuid;

use crate::{Checkpoint, CheckpointObservation, checkpoint};

/// Payload-free identity of a selected, prepared reply.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct HeldReply {
    /// Destination given to the real reply publisher.
    pub destination: String,
    /// Identity of the prepared reply.
    pub message_id: Uuid,
    /// Caller conversation, when available.
    pub correlation_id: Option<Uuid>,
    /// Request that caused the reply, when available.
    pub causation_id: Option<Uuid>,
}

/// A responder-side publisher that gates only replies selected by the test.
pub struct ReplyWithholding<T, F> {
    publisher: T,
    select: F,
    checkpoint: Checkpoint<HeldReply>,
}

/// Wraps the real reply publisher at a fixture boundary.
///
/// Selected envelopes are observed before publication and forwarded unchanged
/// after release. Unselected replies go directly to the publisher. Dropping an
/// observation refuses that publication without fabricating an acknowledgement.
/// The fixture supplies its own caller and shutdown deadlines.
pub fn withhold_replies<T, F>(
    publisher: T,
    select: F,
) -> (
    ReplyWithholding<T, F>,
    mpsc::Receiver<CheckpointObservation<HeldReply>>,
)
where
    T: Transport,
    F: Fn(&str, &Envelope) -> bool + Send + Sync,
{
    let (checkpoint, observations) = checkpoint();
    (
        ReplyWithholding {
            publisher,
            select,
            checkpoint,
        },
        observations,
    )
}

impl<T, F> ReplyWithholding<T, F>
where
    T: Transport,
    F: Fn(&str, &Envelope) -> bool + Send + Sync,
{
    async fn wait_for_release(
        &self,
        destination: &str,
        envelope: &Envelope,
    ) -> Result<(), TransportError> {
        if (self.select)(destination, envelope) {
            self.checkpoint
                .reach(HeldReply {
                    destination: destination.into(),
                    message_id: envelope.id(),
                    correlation_id: envelope.correlation_id(),
                    causation_id: envelope.causation_id(),
                })
                .await
                .map_err(|_| TransportError::Transient)?;
        }
        Ok(())
    }
}

impl<T, F> Transport for ReplyWithholding<T, F>
where
    T: Transport,
    F: Fn(&str, &Envelope) -> bool + Send + Sync,
{
    fn preflight_publish(
        &self,
        destination: &str,
        tenant: Option<&str>,
    ) -> Result<(), TransportError> {
        self.publisher.preflight_publish(destination, tenant)
    }

    async fn publish_scoped(
        &self,
        destination: &str,
        tenant: Option<&str>,
        envelope: &Envelope,
    ) -> Result<(), TransportError> {
        self.publisher.preflight_publish(destination, tenant)?;
        self.wait_for_release(destination, envelope).await?;
        self.publisher
            .publish_scoped(destination, tenant, envelope)
            .await
    }

    async fn publish(&self, destination: &str, envelope: &Envelope) -> Result<(), TransportError> {
        self.wait_for_release(destination, envelope).await?;
        self.publisher.publish(destination, envelope).await
    }
}
