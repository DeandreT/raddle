use chrono::Utc;
use raddle::{
    SubscriptionName,
    wire::{Codecs, Envelope, WireMessage},
};

use super::{EventError, EventStream, ProjectionProgress};
use crate::{Delivery, DeliveryKind, Store};

type EventMapping<T = Envelope> = dyn Fn(&Envelope) -> Result<T, EventError> + Send + Sync;

/// Wire contracts at a relay's typed mapping boundary. The input is the
/// decoder's target version, not a list of historical versions it can upcast.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RelayContracts {
    /// Event consumed by the mapping, as (stable name, version).
    pub input: (&'static str, u32),
    /// Message returned on success, as (stable name, version).
    pub output: (&'static str, u32),
}

impl RelayContracts {
    fn of<E: WireMessage, M: WireMessage>() -> Self {
        Self {
            input: (E::NAME, E::VERSION),
            output: (M::NAME, M::VERSION),
        }
    }
}

/// Typed event contracts accepted by a checked relay. An unregistered
/// contract stops the page without advancing its durable checkpoint.
#[derive(Default)]
pub struct EventRelayMappings {
    maps: BTreeMap<&'static str, Box<EventMapping>>,
    contracts: Vec<RelayContracts>,
}

impl EventRelayMappings {
    /// Binds one event contract to one explicit typed continuation.
    pub fn register<E, M, F>(&mut self, codecs: Codecs, map: F) -> Result<(), EventError>
    where
        E: WireMessage,
        M: WireMessage,
        F: Fn(E) -> Result<M, EventError> + Send + Sync + 'static,
    {
        if self.maps.contains_key(E::NAME) || self.maps.len() >= 256 {
            return Err(EventError::Invalid("duplicate or excessive relay mappings"));
        }
        self.maps.insert(E::NAME, mapping::<E, M, F>(codecs, map)?);
        self.contracts.push(RelayContracts::of::<E, M>());
        Ok(())
    }
}

/// A named event-to-outbox subscription for one configured tenant and stream.
///
/// Registration is local to the application. Only the checkpoint and outgoing
/// work are persisted. The application owns scheduling, retry and shutdown.
pub struct EventRelay {
    store: Store,
    name: SubscriptionName,
    stream: EventStream,
    destination: SubscriptionName,
    contracts: Vec<RelayContracts>,
    map: Box<EventMapping<Option<Envelope>>>,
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
        let map = mapping::<E, M, F>(codecs, map)?;
        let contracts = vec![RelayContracts::of::<E, M>()];
        self.event_relay(name, stream, destination, contracts, move |event| {
            if event.contract() == E::NAME {
                map(event).map(Some)
            } else {
                Ok(None)
            }
        })
    }

    /// Registers a relay that refuses rather than skips an unknown event type.
    /// Repair by registering the newly supported type under the existing
    /// checkpoint name; qualifying events already committed are not repeated.
    pub fn register_checked_event_relay(
        &self,
        name: &str,
        stream: EventStream,
        destination: &str,
        mappings: EventRelayMappings,
    ) -> Result<EventRelay, EventError> {
        let EventRelayMappings {
            maps,
            mut contracts,
        } = mappings;
        if maps.is_empty() {
            return Err(EventError::Invalid("empty checked relay mapping"));
        }
        contracts.sort_unstable_by_key(|pair| pair.input);
        self.event_relay(name, stream, destination, contracts, move |event| {
            let map = maps
                .get(event.contract())
                .ok_or(EventError::UnknownContract)?;
            map(event).map(Some)
        })
    }

    fn event_relay(
        &self,
        name: &str,
        stream: EventStream,
        destination: &str,
        contracts: Vec<RelayContracts>,
        map: impl Fn(&Envelope) -> Result<Option<Envelope>, EventError> + Send + Sync + 'static,
    ) -> Result<EventRelay, EventError> {
        let name = SubscriptionName::try_new(name)
            .map_err(|_| EventError::Invalid("invalid relay name"))?;
        let destination = SubscriptionName::try_new(destination)
            .map_err(|_| EventError::Invalid("invalid relay destination"))?;
        Ok(EventRelay {
            store: self.clone(),
            name,
            stream,
            destination,
            contracts,
            map: Box::new(map),
        })
    }
}

fn mapping<E, M, F>(codecs: Codecs, map: F) -> Result<Box<EventMapping>, EventError>
where
    E: WireMessage,
    M: WireMessage,
    F: Fn(E) -> Result<M, EventError> + Send + Sync + 'static,
{
    for contract in [E::NAME, M::NAME] {
        SubscriptionName::try_new(contract)
            .map_err(|_| EventError::Invalid("invalid relay wire contract"))?;
    }
    if E::VERSION == 0 || M::VERSION == 0 {
        return Err(EventError::Invalid("invalid relay wire version"));
    }
    Ok(Box::new(move |event| {
        let message = map(codecs.decode::<E>(event)?)?;
        Envelope::encode(&message)?
            .correlated(event.correlation_id().unwrap_or(event.id()), event.id())
            .map_err(EventError::from)
    }))
}

impl EventRelay {
    /// Configured subscription name, independent of its checkpoint position.
    pub fn name(&self) -> &str {
        self.name.as_str()
    }

    /// Stream contract and epoch, excluding tenant and stream identity.
    pub fn aggregate(&self) -> (&str, u32) {
        (self.stream.aggregate(), self.stream.epoch())
    }

    /// Remote outbox alias supplied at registration.
    pub fn destination(&self) -> &str {
        self.destination.as_str()
    }

    /// Validated input/output pairs in input-name order. Inspection never
    /// evaluates a codec or mapping and cannot establish a successful send.
    pub fn contracts(&self) -> &[RelayContracts] {
        &self.contracts
    }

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
                let message = (self.map)(&event.envelope);
                let source = self.name.clone();
                let delivery =
                    Delivery::new(DeliveryKind::Remote, self.destination.as_str(), Utc::now());
                Box::pin(async move {
                    let Some(message) = message? else {
                        return Ok(());
                    };
                    scope
                        .stage(
                            source.as_str(),
                            event.stream.tenant(),
                            &message,
                            &[delivery],
                        )
                        .await?;
                    Ok(())
                })
            })
            .await
    }
}
use std::collections::BTreeMap;
