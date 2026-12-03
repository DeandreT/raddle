use std::sync::Arc;

use raddle::SubscriptionName;
use raddle::grouping::GroupId;
use raddle::sequencing::SlotSet;
use raddle::transport::{Transport, TransportError};
use raddle::wire::Envelope;

use crate::topology;
use crate::{Connection, Error, Publisher, Receiver, Route, Topology};

/// Fixed RabbitMQ shards with single-active consumption and manual acknowledgment.
///
/// Shard `0` is the queue `<base>1`. Names and count must agree across publishers
/// and receivers and be disjoint from other shard sets. Drain the old set before
/// changing a base or count: a change can route one group to a different queue.
#[derive(Clone)]
pub struct NativeAckShards {
    slots: Arc<SlotSet>,
    names: Arc<[String]>,
}

impl NativeAckShards {
    /// Validates a base name and 1–256 named slots without connecting to RabbitMQ.
    pub fn new(base: &str, count: usize) -> Result<Self, Error> {
        let slots = SlotSet::new(base, count).map_err(Error::Invalid)?;
        let names = (1..=count)
            .map(|number| {
                let name = format!("{base}{number}");
                topology::validate_name(&name)?;
                SubscriptionName::try_new(name.as_str())
                    .map_err(|_| Error::Invalid("invalid shard queue alias"))?;
                Ok(name)
            })
            .collect::<Result<Arc<[_]>, Error>>()?;
        Ok(Self { slots, names })
    }

    /// Queue names in zero-based slot order.
    pub fn queue_names(&self) -> &[String] {
        &self.names
    }

    /// Explicitly declares durable classic queues with single-active consumption.
    /// Compatible redeclaration preserves queued messages. The broker rejects
    /// incompatible queues; earlier declarations may remain after a failure.
    pub async fn declare(&self, connection: &Connection) -> Result<(), Error> {
        connection
            .declare_topology(&Topology::native_ack_shards(&self.names)?)
            .await
    }

    /// Opens a confirmed publisher bound to this exact set of shard queues.
    /// It does not declare queues.
    pub async fn publisher(&self, connection: &Connection) -> Result<ShardedPublisher, Error> {
        let publisher = connection
            .publisher(self.names.iter().map(|name| Route {
                alias: name.clone(),
                exchange: String::new(),
                routing_key: name.clone(),
            }))
            .await?;
        Ok(ShardedPublisher {
            shards: self.clone(),
            publisher,
        })
    }

    /// Registers a receiver on an existing zero-based slot with one unacked delivery at a time.
    ///
    /// Use queues provisioned by [`Self::declare`] or with the same broker settings.
    /// Run the handler before settling each delivery and finish it before closing.
    /// RabbitMQ selects the active consumer; a broken connection can cause
    /// redelivery even while its former consumer's application code is still running.
    pub async fn receiver(&self, connection: &Connection, slot: usize) -> Result<Receiver, Error> {
        let name = self
            .names
            .get(slot)
            .ok_or(Error::Invalid("shard slot out of range"))?;
        connection.receiver(name, 1).await
    }
}

/// Confirmed publication to one RabbitMQ shard selected by a native group.
pub struct ShardedPublisher {
    shards: NativeAckShards,
    publisher: Publisher,
}

impl ShardedPublisher {
    /// Publishes through RabbitMQ, even when this application also listens on the slot.
    /// Use the same application-owned tenant and group at each publisher; envelope
    /// headers do not determine routing or authenticate them.
    pub async fn publish(
        &self,
        tenant: &str,
        group: &GroupId,
        envelope: &Envelope,
    ) -> Result<(), TransportError> {
        let slot = self.shards.slots.slot(tenant, Some(group), envelope.id());
        self.publisher
            .publish(&self.shards.names[slot], envelope)
            .await
    }

    /// Closes the publisher channel after publication futures finish.
    pub async fn close(self) -> Result<(), Error> {
        self.publisher.close().await
    }
}
