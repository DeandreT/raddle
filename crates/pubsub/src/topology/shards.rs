use std::{marker::PhantomData, sync::Arc};

use raddle::sequencing::SlotSet;
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, WireMessage};
use raddle_postgres::cluster::AgentSpec;

use super::{Provision, PullDefinition, Topology, TopologyError};
use crate::{Publisher, transport::publish_transport_error};

/// One verified topic and its shared pull subscription.
pub struct TopicShard {
    pub(crate) publisher: Publisher,
    pub(crate) subscription: String,
    pub(crate) destination: String,
}

impl TopicShard {
    /// Full project-scoped topic path.
    pub fn topic(&self) -> &str {
        self.publisher.topic()
    }

    /// Full subscription shared by all successive owners of this slot.
    pub fn subscription(&self) -> &str {
        &self.subscription
    }

    /// Exclusive PostgreSQL inbox for this slot.
    pub fn destination(&self) -> &str {
        &self.destination
    }
}

/// Numbered Pub/Sub routes for one project, tenant and resolved message type.
/// The ordinary transport always publishes to the selected broker topic.
pub struct TopicShards<M> {
    slots: Arc<SlotSet>,
    pub(crate) tenant: String,
    pub(crate) channel: tonic::transport::Channel,
    pub(crate) authorization: Option<tonic::metadata::AsciiMetadataValue>,
    bindings: Vec<TopicShard>,
    contract: PhantomData<M>,
}

impl Topology {
    /// Creates or verifies one topic and one same-named pull subscription per
    /// slot. `Owned` adds this manager's prefix; `External` only verifies.
    /// Use disjoint bases for independent topologies sharing a database.
    /// A failed provisioning call may leave earlier pairs in place.
    pub async fn sharded_topics<M: WireMessage>(
        &self,
        base: &str,
        count: usize,
        tenant: &str,
        ownership: Provision,
        ack_deadline_seconds: u16,
    ) -> Result<TopicShards<M>, TopologyError> {
        let slots = SlotSet::new(base, count).map_err(|_| TopologyError::Invalid)?;
        if !(10..=600).contains(&ack_deadline_seconds)
            || M::VERSION == 0
            || raddle::SubscriptionName::try_new(M::NAME).is_err()
        {
            return Err(TopologyError::Invalid);
        }
        let mut bindings = Vec::with_capacity(count);
        for n in 1..=count {
            let name = format!("{base}{n}");
            let destination = format!("global-{name}");
            AgentSpec::exclusive_inbox(&destination, "receiver")
                .map_err(|_| TopologyError::Invalid)?;
            let topic = self.name("topics", &name, ownership)?;
            let publisher = self
                .reply_publisher(&topic, tenant)
                .map_err(|_| TopologyError::Invalid)?;
            bindings.push(TopicShard {
                publisher,
                subscription: self.name("subscriptions", &name, ownership)?,
                destination,
            });
        }
        for (index, binding) in bindings.iter().enumerate() {
            let name = format!("{base}{}", index + 1);
            self.topic(&name, ownership).await?;
            self.pull_subscription(
                PullDefinition {
                    name: &name,
                    topic: binding.topic(),
                    ack_deadline_seconds,
                    ordering: true,
                    filter: None,
                    dead_letters: None,
                },
                ownership,
            )
            .await?;
        }
        Ok(TopicShards {
            slots,
            tenant: tenant.into(),
            bindings,
            contract: PhantomData,
            channel: self.channel.clone(),
            authorization: self.authorization.clone(),
        })
    }
}

impl<M: WireMessage> TopicShards<M> {
    /// Physical pairs ordered by zero-based slot.
    pub fn bindings(&self) -> &[TopicShard] {
        &self.bindings
    }

    /// Selects a slot by the configured tenant and resolved logical group.
    /// The transport ordering key never changes the slot.
    pub fn slot(&self, envelope: &Envelope) -> Result<usize, TransportError> {
        self.route(envelope).map(|(slot, _)| slot)
    }

    pub(crate) fn route<'a>(
        &self,
        envelope: &'a Envelope,
    ) -> Result<(usize, &'a str), TransportError> {
        let dispatch = envelope
            .dispatch()
            .filter(|d| d.is_resolved())
            .ok_or(TransportError::Rejected)?;
        let group = dispatch.group().ok_or(TransportError::Rejected)?;
        if envelope.require_plaintext().is_err()
            || dispatch.partition_key().unwrap_or(group.as_str()).len() > 1024
            || envelope.decode::<M>().is_err()
        {
            return Err(TransportError::Rejected);
        }
        Ok((
            self.slots.slot(&self.tenant, Some(group), envelope.id()),
            dispatch.partition_key().unwrap_or(group.as_str()),
        ))
    }
}

impl<M: WireMessage> Transport for TopicShards<M> {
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
        self.slot(envelope).map(|_| ())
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
        let (slot, key) = self.route(envelope)?;
        self.bindings[slot]
            .publisher
            .publish_shard(envelope, key)
            .await
            .map_err(publish_transport_error)
    }
}
