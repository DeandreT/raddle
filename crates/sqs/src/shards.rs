//! Assigned standard SQS queues with exclusive PostgreSQL companions.
//! No FIFO, NativeAck, implicit polling or background renewal.

use std::{collections::BTreeMap, marker::PhantomData, sync::Arc};

use aws_sdk_sqs::Client;
use chrono::Utc;
use raddle::sequencing::SlotSet;
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, WireMessage};
use raddle_postgres::cluster::{AgentSpec, Cluster, Lease};
use raddle_postgres::{Delivery, DeliveryKind, ExclusiveInbox, Store, Worker};
use sha2::{Digest, Sha256};

use crate::{
    Disposition, Error, Publisher, Queue, QueueDefinition, QueueName, ReceiveSettings, Receiver,
    Route, Timing, Topology,
};

/// One physical queue and the exclusive destination used by every owner.
pub struct Shard {
    queue: Queue,
    destination: String,
    source: String,
}

impl Shard {
    /// Queue on the configured client.
    pub fn queue(&self) -> &Queue {
        &self.queue
    }

    /// Register the typed handler and exclusive inbox agent under this name.
    pub fn destination(&self) -> &str {
        &self.destination
    }
}

/// How to bind each numbered standard queue.
#[derive(Clone, Copy)]
pub enum Provision {
    /// Declare using the configured account's defaults.
    Declare,
    /// Resolve existing queues without creating them.
    Existing,
}

/// Standard queue topology scoped to one client, tenant and canonical type.
pub struct Shards<M> {
    slots: Arc<SlotSet>,
    tenant: String,
    bindings: Vec<Shard>,
    client: Client,
    timing: Timing,
    publisher: Publisher,
    contract: PhantomData<M>,
}

fn names(base: &str, prefix: &str, count: usize) -> Result<Vec<(QueueName, String)>, Error> {
    (1..=count)
        .map(|n| {
            let destination = format!("global-{base}{n}");
            AgentSpec::exclusive_inbox(&destination, "receiver")
                .map_err(|_| Error::Configuration)?;
            let separator = if prefix.is_empty() { "" } else { "-" };
            Ok((
                QueueName::new(format!("{prefix}{separator}{base}{n}"))?,
                destination,
            ))
        })
        .collect()
}

fn slot<M: WireMessage>(
    slots: &SlotSet,
    tenant: &str,
    envelope: &Envelope,
) -> Result<usize, Error> {
    let group = envelope
        .dispatch()
        .filter(|d| d.is_resolved())
        .and_then(|d| d.group())
        .ok_or(Error::Rejected)?;
    envelope.require_plaintext().map_err(|_| Error::Rejected)?;
    envelope.decode::<M>().map_err(|_| Error::Mapping)?;
    Ok(slots.slot(tenant, Some(group), envelope.id()))
}

impl<M: WireMessage> Shards<M> {
    /// Bind `[prefix-]base1` through `[prefix-]baseN`. All participants must
    /// use the same queue URLs. Choose disjoint companion destinations across
    /// independent topologies sharing a jobs table and tenant.
    pub async fn bind(
        client: Client,
        timing: Timing,
        base: &str,
        prefix: &str,
        count: usize,
        tenant: &str,
        provision: Provision,
    ) -> Result<Self, Error> {
        let slots = SlotSet::new(base, count).map_err(|_| Error::Configuration)?;
        if tenant.is_empty()
            || tenant.len() > 128
            || tenant.chars().any(char::is_control)
            || M::VERSION == 0
            || raddle::SubscriptionName::try_new(M::NAME).is_err()
        {
            return Err(Error::Configuration);
        }
        let admin = Topology::new(client.clone(), timing);
        let mut bindings = Vec::with_capacity(count);
        let mut routes = BTreeMap::new();
        for (name, destination) in names(base, prefix, count)? {
            let queue = match provision {
                Provision::Declare => admin.declare(QueueDefinition::new(name)).await?,
                Provision::Existing => admin.resolve(&name, None).await?,
            };
            let source = format!("sqs.shard.{:x}", Sha256::digest(queue.url().as_bytes()));
            routes.insert(destination.clone(), Route::new(queue.clone()));
            bindings.push(Shard {
                queue,
                destination,
                source,
            });
        }
        let publisher = Publisher::new(client.clone(), routes, timing)?;
        Ok(Self {
            slots,
            tenant: tenant.into(),
            bindings,
            client,
            timing,
            publisher,
            contract: PhantomData,
        })
    }

    /// Bindings indexed by zero-based slot.
    pub fn bindings(&self) -> &[Shard] {
        &self.bindings
    }

    /// Choose the physical slot from the trusted tenant and resolved group.
    pub fn slot(&self, envelope: &Envelope) -> Result<usize, Error> {
        slot::<M>(&self.slots, &self.tenant, envelope)
    }

    async fn publish_remote(&self, index: usize, envelope: &Envelope) -> Result<(), Error> {
        self.publisher
            .send_shard(&self.bindings[index].destination, envelope)
            .await
    }

    /// Verify a live assignment before accepting work. `verify` must authenticate
    /// the producer's authority to supply canonical dispatch for this tenant.
    /// Message headers and broker group values alone do not establish authority.
    pub async fn listen(
        self: &Arc<Self>,
        index: usize,
        assignment: Assignment,
        verify: impl Fn(&Envelope) -> Result<(), Error> + Send + Sync + 'static,
    ) -> Result<Listener<M>, ShardError> {
        let binding = self.bindings.get(index).ok_or(Error::Configuration)?;
        let Assignment {
            store,
            worker,
            cluster,
            lease,
        } = assignment;
        let inbox = worker.into_exclusive_inbox(&self.tenant, &binding.destination)?;
        let receiver = Receiver::new(
            self.client.clone(),
            binding.queue.clone(),
            ReceiveSettings {
                batch_size: 1,
                max_in_flight: 1,
                delete_batch_size: 1,
                timing: self.timing,
                ..Default::default()
            },
        )?
        .assigned_standard(verify)?;
        let listener = Listener {
            topology: self.clone(),
            index,
            receiver,
            inbox,
            store,
            cluster,
            lease,
        };
        listener.probe().await?;
        Ok(listener)
    }
}

impl<M: WireMessage> Transport for Shards<M> {
    fn preflight_publish(
        &self,
        destination: &str,
        tenant: Option<&str>,
    ) -> Result<(), TransportError> {
        if destination != self.slots.domain() || tenant != Some(self.tenant.as_str()) {
            return Err(TransportError::Rejected);
        }
        Ok(())
    }
    fn preflight_dispatch(
        &self,
        destination: &str,
        envelope: &Envelope,
    ) -> Result<(), TransportError> {
        if destination != self.slots.domain() {
            return Err(TransportError::Rejected);
        }
        let index = self.slot(envelope)?;
        self.publisher
            .preflight_shard(&self.bindings[index].destination, envelope)?;
        Ok(())
    }
    async fn publish(&self, _: &str, _: &Envelope) -> Result<(), TransportError> {
        Err(TransportError::Rejected)
    }
    async fn publish_scoped(
        &self,
        destination: &str,
        tenant: Option<&str>,
        envelope: &Envelope,
    ) -> Result<(), TransportError> {
        self.preflight_publish(destination, tenant)?;
        self.publish_remote(self.slot(envelope)?, envelope).await?;
        Ok(())
    }
}

/// Use one database and schema for all three database handles.
pub struct Assignment {
    /// Migrated inbox store.
    pub store: Store,
    /// Worker registered for this slot.
    pub worker: Worker,
    /// Issuing cluster.
    pub cluster: Cluster,
    /// Current exclusive assignment.
    pub lease: Lease,
}

/// A failed delete can follow successful admission. Never republish on error.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ShardError {
    /// Invalid route, delivery, or SQS operation failure.
    #[error(transparent)]
    Broker(#[from] Error),
    /// Assignment or custody failure.
    #[error(transparent)]
    Store(#[from] raddle_postgres::Error),
}

/// Renew membership and the assignment externally. Stop and join all operations
/// before transferring this slot. Retry contention outside the running handler.
pub struct Listener<M> {
    topology: Arc<Shards<M>>,
    index: usize,
    receiver: Receiver,
    inbox: ExclusiveInbox,
    store: Store,
    cluster: Cluster,
    lease: Lease,
}

impl<M: WireMessage> Listener<M> {
    async fn probe(&self) -> Result<(), ShardError> {
        let mut scope = self.store.begin().await?;
        let result = scope
            .enforce_exclusive_admission(
                &self.cluster,
                &self.lease,
                &self.topology.bindings[self.index].destination,
            )
            .await;
        scope.rollback().await?;
        result.map_err(raddle_postgres::Error::from)?;
        Ok(())
    }

    async fn admit(&self, envelope: &Envelope) -> Result<(), ShardError> {
        let binding = &self.topology.bindings[self.index];
        let now = Utc::now();
        let mut delivery = Delivery::new(DeliveryKind::ExclusiveInbox, &binding.destination, now);
        delivery.partition_key = Some(binding.destination.clone());
        let mut scope = self.store.begin().await?;
        scope
            .stage_received_exclusive(
                &binding.source,
                &self.topology.tenant,
                envelope,
                &delivery,
                (&self.cluster, &self.lease),
                None,
            )
            .await?;
        scope.commit(now).await?;
        Ok(())
    }

    /// Admit an owned original directly, otherwise publish to the selected queue.
    /// An unsuccessful local admission never triggers a speculative second send.
    pub async fn send(&self, envelope: &Envelope) -> Result<(), ShardError> {
        let index = self.topology.slot(envelope)?;
        if index == self.index {
            return self.admit(envelope).await;
        }
        self.topology.publish_remote(index, envelope).await?;
        Ok(())
    }

    /// Pull at most one receipt. Only confirmed durable custody permits delete.
    /// On refusal, let SQS make the original visible again. No database lock
    /// spans a broker request. `false` means this pull returned no receipt.
    pub async fn intake(&mut self) -> Result<bool, ShardError> {
        self.probe().await?;
        let Some(mut item) = self.receiver.receive().await?.pop() else {
            return Ok(false);
        };
        if self.topology.slot(item.envelope()?)? != self.index {
            return Err(Error::Rejected.into());
        }
        let mut result = Ok(());
        self.receiver
            .process(&mut item, async |envelope| {
                result = self.admit(envelope).await;
                if result.is_ok() {
                    Disposition::Complete
                } else {
                    Disposition::Leave
                }
            })
            .await?;
        result?;
        Ok(true)
    }

    /// Execute at most one assigned inbox job. A false result is never a grant.
    pub async fn dispatch(&mut self, limit: u32) -> Result<bool, ShardError> {
        Ok(self
            .inbox
            .poll_assigned(&self.cluster, &self.lease, limit)
            .await?)
    }
}
