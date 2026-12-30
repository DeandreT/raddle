use std::{future::Future, sync::Arc};

use chrono::{DateTime, Utc};
use futures_util::io::{AsyncRead, AsyncWrite};
use raddle::sequencing::SlotSet;
use raddle::transport::{Transport, TransportError};
use raddle::wire::Envelope;
use tiberius::Client;
use uuid::Uuid;

use super::{
    Delivery, Disposition, Error, Lane, Layout, Scope, Store, Work, destination, validate_key,
};

/// An owned publisher for numbered destinations in the shared custody table.
/// It neither provisions tables nor starts listeners.
pub struct ShardedQueuePublisher<F> {
    store: Store<F>,
    tenant: String,
    source: String,
    map: QueueMap,
}

struct QueueMap {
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
        Ok(ShardedQueuePublisher {
            store: self,
            tenant: tenant.into(),
            source: source.into(),
            map: QueueMap::new(base, count)?,
        })
    }
}

impl QueueMap {
    fn new(base: &str, count: usize) -> Result<Self, Error> {
        let slots = SlotSet::new(base, count).map_err(Error::Invalid)?;
        let queues = (1..=count)
            .map(|number| {
                let name = format!("{base}{number}");
                destination(&name)?;
                Ok(name)
            })
            .collect::<Result<_, Error>>()?;
        Ok(Self { slots, queues })
    }

    fn slot_for(&self, tenant: &str, envelope: &Envelope) -> Result<usize, TransportError> {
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
        Ok(self.slots.slot(tenant, Some(group), envelope.id()))
    }
}

impl<F> ShardedQueuePublisher<F> {
    /// Queue destinations in zero-based slot order.
    pub fn queues(&self) -> &[String] {
        &self.map.queues
    }

    /// Select using the resolved logical group, including a matched empty
    /// group. A separate transport partition key stays in the envelope.
    pub fn queue_for(&self, envelope: &Envelope) -> Result<&str, TransportError> {
        let index = self.map.slot_for(&self.tenant, envelope)?;
        Ok(&self.map.queues[index])
    }
}

impl<F, S, O> Transport for ShardedQueuePublisher<F>
where
    F: Fn() -> O + Send + Sync,
    O: Future<Output = Result<Client<S>, Error>> + Send,
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    fn preflight_publish(&self, name: &str, tenant: Option<&str>) -> Result<(), TransportError> {
        if name != self.map.slots.domain() || tenant != Some(self.tenant.as_str()) {
            return Err(TransportError::Rejected);
        }
        Ok(())
    }

    fn preflight_dispatch(&self, name: &str, envelope: &Envelope) -> Result<(), TransportError> {
        if name != self.map.slots.domain() {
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

/// One numbered transport queue for a trusted tenant. This binding grants no
/// exclusive ownership and does not create a companion inbox.
pub struct ShardedQueueReceiver {
    tenant: String,
    map: QueueMap,
    slot: usize,
}

impl ShardedQueueReceiver {
    /// Bind a zero-based slot using the publisher's base and queue count.
    pub fn new(tenant: &str, base: &str, count: usize, slot: usize) -> Result<Self, Error> {
        validate_key(tenant)?;
        let map = QueueMap::new(base, count)?;
        if slot >= map.queues.len() {
            return Err(Error::Invalid("queue slot"));
        }
        Ok(Self {
            tenant: tenant.into(),
            map,
            slot,
        })
    }

    /// Exact physical destination, e.g. `orders1` for slot zero of `orders`.
    pub fn queue(&self) -> &str {
        &self.map.queues[self.slot]
    }

    fn target(&self, tenant: &str) -> Result<&str, Error> {
        if tenant != self.tenant {
            return Err(Error::Invalid("queue tenant"));
        }
        Ok(self.queue())
    }

    fn dispatch<'a>(
        &self,
        envelope: Envelope,
        work: impl FnOnce(Envelope) -> Work<'a, Disposition>,
    ) -> Work<'a, Disposition> {
        if self.map.slot_for(&self.tenant, &envelope) != Ok(self.slot) {
            return Box::pin(async { Err(Error::Invalid("queue dispatch")) });
        }
        work(envelope)
    }

    /// Poll inside an existing tenant transaction. A tenant mismatch fails
    /// before polling. An invalid or misplaced row makes the transaction
    /// rollback-only before `work` runs and may be selected again.
    /// The row lock does not serialize a shard: `READPAST` can skip locked rows.
    pub async fn process_one<'connection, S, F>(
        &self,
        scope: &mut Scope<'connection, S>,
        layout: Layout,
        now: DateTime<Utc>,
        work: F,
    ) -> Result<Option<Uuid>, Error>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send,
        F: for<'a> FnOnce(Envelope, &'a mut Scope<'connection, S>) -> Work<'a, Disposition> + Send,
    {
        let target = self.target(scope.tenant())?;
        scope
            .process_one(Lane::Queue, target, layout, now, |envelope, scope| {
                self.dispatch(envelope, |checked| work(checked, scope))
            })
            .await
    }
}

#[cfg(test)]
mod tests;
