use std::{future::Future, sync::Arc};

use chrono::Utc;
use futures_util::io::{AsyncRead, AsyncWrite};
use raddle::sequencing::SlotSet;
use raddle::transport::{Transport, TransportError};
use raddle::wire::Envelope;
use tiberius::Client;

use super::{Delivery, Error, Lane, Store, destination, validate_key};

/// An owned publisher for numbered destinations in the shared custody table.
/// It neither provisions tables nor starts listeners.
pub struct ShardedQueuePublisher<F> {
    store: Store<F>,
    tenant: String,
    source: String,
    slots: Arc<SlotSet>,
    queues: Vec<String>,
}

impl<F> Store<F> {
    /// Bind the logical `base` to `base1` through `baseN` (1–256 queues).
    /// Register the result as a remote transport under `base`. Use the same
    /// count and trusted tenant across publishers and reserve disjoint queue
    /// names for independent bindings. This operation performs no I/O.
    pub fn into_sharded_queue_publisher(
        self,
        tenant: &str,
        source: &str,
        base: &str,
        count: usize,
    ) -> Result<ShardedQueuePublisher<F>, Error> {
        validate_key(tenant)?;
        validate_key(source)?;
        let slots = SlotSet::new(base, count).map_err(Error::Invalid)?;
        let queues = (1..=count)
            .map(|number| {
                let name = format!("{base}{number}");
                destination(&name)?;
                Ok(name)
            })
            .collect::<Result<_, Error>>()?;
        Ok(ShardedQueuePublisher {
            store: self,
            tenant: tenant.into(),
            source: source.into(),
            slots,
            queues,
        })
    }
}

impl<F> ShardedQueuePublisher<F> {
    /// Queue destinations in zero-based slot order.
    pub fn queues(&self) -> &[String] {
        &self.queues
    }

    /// Select using the resolved logical group, including a matched empty
    /// group. A separate transport partition key stays in the envelope.
    pub fn queue_for(&self, envelope: &Envelope) -> Result<&str, TransportError> {
        envelope
            .require_plaintext()
            .map_err(|_| TransportError::Rejected)?;
        let group = envelope
            .dispatch()
            .filter(|dispatch| dispatch.is_resolved())
            .and_then(|dispatch| dispatch.group())
            .ok_or(TransportError::Rejected)?;
        envelope
            .validate(Default::default())
            .map_err(|_| TransportError::Rejected)?;
        let index = self.slots.slot(&self.tenant, Some(group), envelope.id());
        Ok(&self.queues[index])
    }
}

impl<F, S, O> Transport for ShardedQueuePublisher<F>
where
    F: Fn() -> O + Send + Sync,
    O: Future<Output = Result<Client<S>, Error>> + Send,
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    fn preflight_publish(&self, name: &str, tenant: Option<&str>) -> Result<(), TransportError> {
        if name != self.slots.domain() || tenant != Some(self.tenant.as_str()) {
            return Err(TransportError::Rejected);
        }
        Ok(())
    }

    fn preflight_dispatch(&self, name: &str, envelope: &Envelope) -> Result<(), TransportError> {
        if name != self.slots.domain() {
            return Err(TransportError::Rejected);
        }
        self.queue_for(envelope).map(|_| ())
    }

    async fn publish(&self, _: &str, _: &Envelope) -> Result<(), TransportError> {
        Err(TransportError::Rejected)
    }

    async fn publish_scoped(
        &self,
        name: &str,
        tenant: Option<&str>,
        envelope: &Envelope,
    ) -> Result<(), TransportError> {
        self.preflight_publish(name, tenant)?;
        let target = self.queue_for(envelope)?;
        let delivery = Delivery::new(&self.source, Lane::Queue, target, Utc::now())
            .map_err(|_| TransportError::Rejected)?;
        self.store
            .publish_queue(&self.tenant, delivery, envelope)
            .await
    }
}

#[cfg(test)]
mod tests;
