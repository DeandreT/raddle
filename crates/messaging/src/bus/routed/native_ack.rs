use super::*;
use raddle::sequencing::SlotSet;
use raddle_postgres::cluster::{Cluster, ClusterError, Lease, NativeSlotGrant};

/// Broker families supporting the assigned callback contract. Adapters must
/// separately verify the actual queue/topic, subscription and sender authority.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum NativeAckProvider {
    /// Single-active, manual-ack RabbitMQ queue.
    RabbitMq,
    /// Durable exclusive Pulsar subscription.
    Pulsar,
    /// Standard SQS queue with renewed visibility. FIFO is not supported.
    StandardSqs,
}

/// Trusted binding, shareable before assignment. No receive or local shortcut.
#[derive(Clone)]
pub struct NativeAckIngress {
    endpoint: ReceivingEndpoint,
    slots: Arc<SlotSet>,
    slot: usize,
    agent: String,
    verify: Arc<dyn Fn(&Envelope) -> bool + Send + Sync>,
}

/// Single-owner listener grant. Keep it through receive, callback, settlement
/// and provider close. Dropping it does not confirm withdrawal.
pub struct AssignedNativeAck {
    binding: NativeAckIngress,
    grant: NativeSlotGrant,
    outstanding: bool,
}

impl MessageBus {
    /// Bind a managed inline handler endpoint to one physical `<base>N` slot.
    /// `verify` must authenticate the producer's authority to set canonical
    /// dispatch. Never derive origin, topology or endpoint from message headers.
    pub fn bind_native_ack(
        &self,
        endpoint: &str,
        origin: TrustedOrigin,
        provider: NativeAckProvider,
        slots: Arc<SlotSet>,
        slot: usize,
        verify: impl Fn(&Envelope) -> bool + Send + Sync + 'static,
    ) -> Result<NativeAckIngress, BusError> {
        if !matches!(self.0.mode, BusMode::Managed)
            || slot >= slots.len()
            || !self.0.handlers.keys().any(|(name, _)| name == endpoint)
        {
            return Err(BusError::Invalid(
                "expected a managed native slot and registered handler",
            ));
        }
        let endpoint = self.bind_inline_ingress(endpoint, origin)?.endpoint;
        let family = match provider {
            NativeAckProvider::RabbitMq => "rabbitmq",
            NativeAckProvider::Pulsar => "pulsar",
            NativeAckProvider::StandardSqs => "sqs",
        };
        // Scope ownership to the physical input, independent of handler alias,
        // lane count, tenant or process. Keep the bounded AgentSpec identifier.
        let key = format!("{family}:{}{}", slots.domain(), slot + 1);
        let digest = format!("{:x}", Sha256::digest(key.as_bytes()));
        Ok(NativeAckIngress {
            endpoint,
            slots,
            slot,
            agent: format!("native.{}", &digest[..56]),
            verify: Arc::new(verify),
        })
    }
}

impl NativeAckIngress {
    /// Use this exact name for AgentSpec and the Host startable listener.
    pub fn agent(&self) -> &str {
        &self.agent
    }

    /// Claim before opening the receiver. `None` means prior custody is
    /// unresolved; never attach, poll or report readiness in that case.
    pub async fn activate(
        &self,
        cluster: Cluster,
        lease: Lease,
    ) -> Result<Option<AssignedNativeAck>, ClusterError> {
        if self.agent != lease.agent() {
            return Err(ClusterError::StaleLease);
        }
        Ok(cluster
            .claim_native_slot(&lease)
            .await?
            .map(|grant| AssignedNativeAck {
                binding: self.clone(),
                grant,
                outstanding: false,
            }))
    }
}

impl AssignedNativeAck {
    /// Check before pulling and again before settlement. A failed check
    /// withholds positive settlement; it does not release the slot.
    pub async fn check(&self) -> Result<(), ClusterError> {
        self.grant.check().await
    }

    /// Run one canonical delivery through the registered handler, including
    /// returned effects. Only success is eligible for positive settlement.
    /// After every attempt (including cancellation), finish the delivery
    /// before calling `settled`. Do not cancel admitted work on graceful stop.
    pub async fn dispatch(
        &mut self,
        envelope: Envelope,
        cancellation: &Cancellation,
    ) -> Result<(), BusError> {
        if self.outstanding {
            return Err(BusError::Invalid("native delivery still outstanding"));
        }
        self.outstanding = true;
        let binding = &self.binding;
        let ReceivingEndpoint {
            bus,
            destination,
            origin,
            ..
        } = &binding.endpoint;
        envelope.validate(Default::default())?;
        envelope.require_plaintext()?;
        let group = envelope
            .dispatch()
            .filter(|d| d.is_resolved() && d.partition_key().is_none())
            .and_then(|d| d.group())
            .ok_or(BusError::Invalid("expected resolved native group only"))?;
        if binding
            .slots
            .slot(origin.tenant(), Some(group), envelope.id())
            != binding.slot
            || !(binding.verify)(&envelope)
        {
            return Err(BusError::Invalid("untrusted or misrouted native delivery"));
        }
        let context = MessageContext::new(origin.clone(), envelope, Utc::now())
            .with_cancellation(cancellation.child())
            .with_bus(bus.clone());
        let mut guard = CancelOnDrop(Some(context.cancellation().clone()));
        let admission = bus.dispatch_endpoint(
            destination,
            context,
            None,
            None,
            &[],
            None,
            Some(&self.grant),
        );
        let result = tokio::select! {
            biased;
            () = cancellation.cancelled() => Err(QueueError::Cancelled.into()),
            result = bus.with_endpoint_deadline(destination, admission) => result,
        };
        guard.0 = None;
        result
    }

    /// The adapter has joined settlement or finished relinquishing this
    /// delivery for broker recovery. This does not release listener custody.
    pub fn settled(&mut self) {
        self.outstanding = false;
    }

    /// Consume after successful provider withdrawal and joined settlement.
    /// On uncertain close leave the grant in place instead.
    pub async fn withdraw(self) -> Result<(), ClusterError> {
        if self.outstanding {
            return Err(ClusterError::Invalid("native delivery still outstanding"));
        }
        self.grant.withdraw().await
    }
}
