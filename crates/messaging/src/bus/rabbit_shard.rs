use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use futures_util::stream::{FuturesUnordered, StreamExt};
use raddle::sequencing::SlotSet;
use raddle::wire::Envelope;
use raddle_host::{Host, HostError, RestartPolicy, ServiceContext, ServiceFailure};
use raddle_rabbitmq::{Connection, Error, HeldMessage, NativeAckShards, Receiver, Requeue};

use super::{BusError, Endpoint, MessageBus};
use crate::{BoxFuture, MessageContext, QueueMode, TrustedOrigin};

/// One host-owned RabbitMQ shard and its sequential execution lanes.
///
/// The queue must have single-active consumption configured. The bound origin
/// comes from the application's broker trust boundary, never from the envelope.
pub struct RabbitShardListener {
    bus: MessageBus,
    destination: String,
    origin: TrustedOrigin,
    shards: NativeAckShards,
    slot: usize,
    lanes: Arc<SlotSet>,
    prefetch: u16,
}

impl MessageBus {
    /// Binds one RabbitMQ shard to registered `BusBuilder::handle` handlers at
    /// an inline endpoint. Inline is required so broker ACK follows the actual
    /// handler return. Select 1–128 sequential lanes; prefetch is twice that.
    ///
    /// All senders and receivers for this shard set must agree on the tenant
    /// and shard configuration. Use [`NativeAckShards::declare`] or queues
    /// provisioned equivalently by the application.
    pub fn rabbit_shard(
        &self,
        destination: &str,
        origin: TrustedOrigin,
        shards: NativeAckShards,
        slot: usize,
        lanes: u16,
    ) -> Result<RabbitShardListener, BusError> {
        self.0.require_messaging()?;
        let Some(Endpoint::Local(queue)) = self.0.endpoints.get(destination) else {
            return Err(BusError::Invalid(
                "RabbitMQ shard requires a local handler endpoint",
            ));
        };
        if queue.mode() != QueueMode::Inline || !(1..=128).contains(&lanes) {
            return Err(BusError::Invalid(
                "invalid RabbitMQ shard execution settings",
            ));
        }
        let name = shards
            .queue_names()
            .get(slot)
            .ok_or(BusError::Invalid("unknown RabbitMQ shard"))?;
        let lane_set = SlotSet::new(name, usize::from(lanes)).map_err(BusError::Invalid)?;
        Ok(RabbitShardListener {
            bus: self.clone(),
            destination: destination.into(),
            origin,
            shards,
            slot,
            lanes: lane_set,
            prefetch: lanes * 2,
        })
    }
}

struct Job {
    lane: usize,
    envelope: Envelope,
    delivery: HeldMessage,
}

impl RabbitShardListener {
    /// Registers one external consumer with the host. Suppressed hosts skip it
    /// and the connection stays caller-owned. Requests stop intake, finish
    /// admitted work within the host's grace period, then close the channel.
    /// Unsettled deliveries can be redelivered. An unexpected connection loss
    /// is not a coordinated handoff and may overlap with former handler work.
    pub fn attach(
        self,
        host: &mut Host,
        name: &str,
        connection: Connection,
    ) -> Result<(), HostError> {
        let registration = Arc::new(self);
        host.external_service(name, RestartPolicy::NEVER, move |context| {
            let registration = Arc::clone(&registration);
            let connection = connection.clone();
            async move {
                let mut receiver = registration
                    .shards
                    .receiver_with_prefetch(&connection, registration.slot, registration.prefetch)
                    .await
                    .map_err(|_| ServiceFailure::Permanent)?;
                let handled = registration.run(&mut receiver, context).await;
                let closed = receiver.close().await;
                handled.and(closed).map_err(|_| ServiceFailure::Permanent)
            }
        })
    }

    async fn run(&self, receiver: &mut Receiver, mut context: ServiceContext) -> Result<(), Error> {
        let mut pending = VecDeque::new();
        let mut active = FuturesUnordered::<BoxFuture<'_, Result<(), Error>>>::new();
        let mut receiving = true;
        context.set_ready(true);
        while receiving || !pending.is_empty() || !active.is_empty() {
            self.launch(&mut pending, &mut active);
            tokio::select! {
                biased;
                () = context.cancelled(), if receiving => {
                    // Keep the SAC consumer registered during the drain. Cancelling
                    // it here would let a standby run before the old handler exits.
                    receiving = false;
                }
                Some(settlement) = active.next(), if !active.is_empty() => settlement?,
                delivery = receiver.receive(Duration::from_secs(1)), if receiving => {
                    if let Some(mut delivery) = delivery? {
                        match self.job(&delivery) {
                            Some((lane, envelope)) => pending.push_back(Job { lane, envelope, delivery }),
                            None => delivery.reject(Requeue::No).await?,
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn job(&self, delivery: &HeldMessage) -> Option<(usize, Envelope)> {
        let envelope = delivery.decode().ok()?;
        envelope.require_plaintext().ok()?;
        let dispatch = envelope.dispatch()?;
        let group = dispatch.group()?;
        let tenant = self.origin.tenant();
        if dispatch.partition_key().is_some()
            || self.shards.slot_for(tenant, group, &envelope) != self.slot
        {
            return None;
        }
        Some((
            self.lanes.slot(tenant, Some(group), envelope.id()),
            envelope,
        ))
    }

    fn launch<'a>(
        &'a self,
        pending: &mut VecDeque<Job>,
        active: &mut FuturesUnordered<BoxFuture<'a, Result<(), Error>>>,
    ) {
        while let Some((position, lease)) =
            pending.iter().enumerate().find_map(|(position, job)| {
                self.lanes
                    .try_reserve(job.lane)
                    .map(|lease| (position, lease))
            })
        {
            let Some(Job {
                envelope,
                mut delivery,
                ..
            }) = pending.remove(position)
            else {
                break;
            };
            active.push(Box::pin(async move {
                let _lease = lease;
                let context = MessageContext::new(self.origin.clone(), envelope, Utc::now())
                    .with_bus(self.bus.clone());
                if self
                    .bus
                    .admit(&self.destination, context, None, None, &[], None)
                    .await
                    .is_ok()
                {
                    delivery.complete().await
                } else {
                    delivery.reject(Requeue::No).await
                }
            }));
        }
    }
}
