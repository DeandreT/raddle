use std::sync::Arc;

use chrono::Utc;
use raddle::transport::TransportError;
use raddle::wire::{Envelope, WireMessage};
use raddle_postgres::cluster::{Cluster, Lease};
use raddle_postgres::{Delivery, DeliveryKind, Error as StoreError, ExclusiveInbox, Store, Worker};
use tokio::time::timeout;

use super::{
    Custody, DeliveryReport, Error, NATIVE_CONTENT_TYPE, STORE_TIMEOUT, Subscriber,
    delivery_message_id,
};
use crate::TopicShards;

/// Caller-owned placement for one durable companion. Use the same database
/// and schema for the store, worker and assignment.
pub struct ShardAssignment {
    /// Store for the original canonical message.
    pub store: Store,
    /// Worker with the typed handler for this slot's destination.
    pub worker: Worker,
    /// Cluster that issued the assignment.
    pub cluster: Cluster,
    /// Current exclusive inbox assignment.
    pub lease: Lease,
}

/// Configuration, broker or durable assignment failure.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ShardError {
    /// Invalid subscription or pull failure.
    #[error(transparent)]
    Broker(#[from] Error),
    /// The assignment or PostgreSQL operation failed.
    #[error(transparent)]
    Store(#[from] StoreError),
}

/// One caller-polled subscription and its exclusive durable companion.
/// Renew the assignment externally; stop and join operations before transfer.
pub struct AssignedTopic<M> {
    topology: Arc<TopicShards<M>>,
    index: usize,
    subscriber: Subscriber<M>,
    inbox: ExclusiveInbox,
    cluster: Cluster,
    lease: Lease,
}

impl<M: WireMessage> TopicShards<M> {
    /// Verifies the exact destination and live lease without starting a pull.
    pub async fn listen(
        self: &Arc<Self>,
        index: usize,
        assignment: ShardAssignment,
    ) -> Result<AssignedTopic<M>, ShardError> {
        let binding = self.bindings().get(index).ok_or(Error::Configuration)?;
        let ShardAssignment {
            store,
            worker,
            cluster,
            lease,
        } = assignment;
        if lease.agent()
            != ExclusiveInbox::agent_name(binding.destination()).map_err(StoreError::from)?
        {
            return Err(Error::Configuration.into());
        }
        let subscriber = Subscriber::new(
            self.channel.clone(),
            binding.subscription(),
            &self.tenant,
            binding.destination(),
            store,
        )?;
        let inbox = worker.into_exclusive_inbox(&self.tenant, binding.destination())?;
        let receiver = AssignedTopic {
            topology: self.clone(),
            index,
            subscriber,
            inbox,
            cluster,
            lease,
        };
        receiver.check_assignment().await?;
        Ok(receiver)
    }
}

impl<M: WireMessage> AssignedTopic<M> {
    async fn check_assignment(&self) -> Result<(), StoreError> {
        let mut scope = self.subscriber.store.begin().await?;
        let grant = scope
            .enforce_exclusive_admission(&self.cluster, &self.lease, &self.subscriber.destination)
            .await;
        scope.rollback().await?;
        grant.map_err(StoreError::from)
    }

    async fn admit(&self, envelope: &Envelope) -> Result<(), StoreError> {
        let now = Utc::now();
        let sub = &self.subscriber;
        let mut delivery = Delivery::new(DeliveryKind::ExclusiveInbox, &sub.destination, now);
        delivery.partition_key = Some(sub.destination.clone());
        let mut scope = sub.store.begin().await?;
        scope
            .stage_received_exclusive(
                &sub.source,
                &sub.tenant,
                envelope,
                &delivery,
                (&self.cluster, &self.lease),
                None,
            )
            .await?;
        scope.commit(now).await
    }

    /// Sends to a remote topic or directly commits custody for this assignment.
    /// A local error, including an uncertain commit, never triggers a broker send.
    pub async fn send(&self, envelope: &Envelope) -> Result<(), TransportError> {
        let (slot, key) = self.topology.route(envelope)?;
        if slot != self.index {
            return self.topology.bindings()[slot]
                .publisher
                .publish_shard(envelope, key)
                .await
                .map_err(crate::transport::publish_transport_error);
        }
        self.admit(envelope).await.map_err(|error| match error {
            StoreError::IdentityConflict | StoreError::Invalid(_) | StoreError::Wire(_) => {
                TransportError::Rejected
            }
            _ => TransportError::Transient,
        })
    }

    /// Checks the grant before Pull, then fences admission again inside the
    /// commit. Only committed custody permits ACK. Settlement remains separate.
    pub async fn intake(&mut self) -> Result<Option<DeliveryReport>, ShardError> {
        self.check_assignment().await?;
        let auth = self.topology.authorization.as_ref();
        let Some(item) = self.subscriber.pull(1, auth).await?.pop() else {
            return Ok(None);
        };
        if item.ack_id.is_empty() {
            return Err(Error::InvalidResponse.into());
        }
        let message_id = delivery_message_id(&item);
        let accepted = item.message.and_then(|message| {
            if message.attributes.get("content-type")? != NATIVE_CONTENT_TYPE {
                return None;
            }
            let key = message.ordering_key.clone();
            let envelope = self.subscriber.envelope(message, true)?;
            let (slot, expected) = self.topology.route(&envelope).ok()?;
            (slot == self.index && key == expected).then_some(envelope)
        });
        let custody = match accepted {
            Some(envelope) => match timeout(STORE_TIMEOUT, self.admit(&envelope)).await {
                Ok(Ok(())) => Custody::Committed,
                Ok(Err(StoreError::IdentityConflict)) => Custody::Conflict,
                _ => Custody::Unavailable,
            },
            None => Custody::Invalid,
        };
        Ok(Some(
            self.subscriber
                .settle(item.ack_id, message_id, custody, auth)
                .await,
        ))
    }

    /// Releases expired claims and executes at most one job. A false result
    /// can mean busy, latched or empty; it never grants ownership.
    pub async fn dispatch(&mut self, release_limit: u32) -> Result<bool, StoreError> {
        self.inbox
            .poll_assigned(&self.cluster, &self.lease, release_limit)
            .await
    }
}
