use chrono::Utc;
use raddle::{
    SubscriptionName,
    wire::{Codecs, Envelope, WireMessage},
};

use super::{EventError, EventStream, ProjectionProgress};
use crate::{Delivery, DeliveryKind, Store};

type EventMapping = dyn Fn(&Envelope) -> Result<Envelope, EventError> + Send + Sync;

/// A named event-to-outbox subscription for one configured tenant and stream.
///
/// Registration is local to the application. Only the checkpoint and outgoing
/// work are persisted. The application owns scheduling, retry and shutdown.
pub struct EventRelay {
    store: Store,
    name: SubscriptionName,
    stream: EventStream,
    event_contract: &'static str,
    destination: SubscriptionName,
    map: Box<EventMapping>,
}

impl Store {
    /// Registers one event type and a fallible typed mapping to a message for a
    /// configured remote outbox destination. This performs no database work.
    ///
    /// The name identifies the persisted projection checkpoint together with
    /// the stream's tenant and UUID. Re-register with the same name and stream to
    /// resume; reserve that checkpoint key for this relay. The mapping must not
    /// perform external effects. Other event contracts never reach the mapping.
    pub fn register_event_relay<E, M, F>(
        &self,
        name: &str,
        stream: EventStream,
        codecs: Codecs,
        destination: &str,
        map: F,
    ) -> Result<EventRelay, EventError>
    where
        E: WireMessage,
        M: WireMessage,
        F: Fn(E) -> Result<M, EventError> + Send + Sync + 'static,
    {
        let name = SubscriptionName::try_new(name)
            .map_err(|_| EventError::Invalid("invalid relay name"))?;
        let destination = SubscriptionName::try_new(destination)
            .map_err(|_| EventError::Invalid("invalid relay destination"))?;
        for contract in [E::NAME, M::NAME] {
            SubscriptionName::try_new(contract)
                .map_err(|_| EventError::Invalid("invalid relay wire contract"))?;
        }
        if E::VERSION == 0 || M::VERSION == 0 {
            return Err(EventError::Invalid("invalid relay wire version"));
        }
        Ok(EventRelay {
            store: self.clone(),
            name,
            stream,
            event_contract: E::NAME,
            destination,
            map: Box::new(move |event| {
                let message = map(codecs.decode::<E>(event)?)?;
                Envelope::encode(&message)?
                    .correlated(event.correlation_id().unwrap_or(event.id()), event.id())
                    .map_err(EventError::from)
            }),
        })
    }
}

impl EventRelay {
    /// Scans one page of 1–256 stream events. Progress counts all scanned
    /// events, including nonmatches, which advance the checkpoint without
    /// staging a message. Failure rolls back the whole page.
    ///
    /// Each match stages a new outgoing message under the configured tenant,
    /// with the original event UUID as causation ID. The message and checkpoint
    /// commit together. The ordinary outbox worker publishes separately.
    pub async fn run_once(&self, limit: u32) -> Result<ProjectionProgress, EventError> {
        self.store
            .project_stream(self.name.as_str(), &self.stream, limit, |event, scope| {
                if event.envelope.contract() != self.event_contract {
                    return Box::pin(async { Ok(()) });
                }
                let message = (self.map)(&event.envelope);
                let source = self.name.clone();
                let delivery =
                    Delivery::new(DeliveryKind::Remote, self.destination.as_str(), Utc::now());
                Box::pin(async move {
                    scope
                        .stage(
                            source.as_str(),
                            event.stream.tenant(),
                            &message?,
                            &[delivery],
                        )
                        .await?;
                    Ok(())
                })
            })
            .await
    }
}
