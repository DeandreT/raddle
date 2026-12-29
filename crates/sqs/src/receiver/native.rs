//! Assigned callbacks for a trusted standard queue. No companion inbox.

use super::{
    Client, Delivery, Duration, Error, Instant, ListenMode, Queue, ReceiveSettings, Receiver,
    lease_expiry,
};
use raddle::sequencing::SlotSet;
use raddle::wire::Envelope;
use raddle_host::{Host, HostError, PostgresAgentListener, PostgresAgentStart, ServiceFailure};
use raddle_messaging::{
    AssignedNativeAck, Cancellation, MessageBus, NativeAckIngress, NativeAckProvider, TrustedOrigin,
};
use raddle_postgres::cluster::{Cluster, ClusterError, NativeSlotRetirement, Node};
use std::sync::Arc;
use tokio::sync::{Mutex, watch};

/// One trusted SDK client and queue URL for a single physical slot.
#[derive(Clone)]
pub struct NativeQueue {
    client: Client,
    queue: Queue,
    settings: ReceiveSettings,
    ingress: NativeAckIngress,
}

/// Keep this handle until the Host has joined. Retry a failed SQL withdrawal
/// with the original token. An empty handle cannot release a lost listener.
#[derive(Clone, Default)]
pub struct NativeRetirement(Arc<Mutex<Option<NativeSlotRetirement>>>);

impl NativeRetirement {
    /// Returns false if there is no confirmed provider close awaiting release.
    pub async fn retry(&self) -> Result<bool, ClusterError> {
        let mut pending = self.0.lock().await;
        let Some(token) = pending.as_ref() else {
            return Ok(false);
        };
        token.withdraw().await?;
        *pending = None;
        Ok(true)
    }
}

impl NativeQueue {
    /// Bind the exact trusted account URL and client to `<base>N`. Include any
    /// prefix in the slot domain. All peers must use the same account, region,
    /// namespace, tenant and topology. The verifier must authenticate producer
    /// authority for this tenant and canonical dispatch, independently of SQS
    /// group attributes. Configure one receipt, long polling and NativeAck.
    #[allow(clippy::too_many_arguments)]
    pub fn bind(
        client: Client,
        queue: Queue,
        settings: ReceiveSettings,
        bus: &MessageBus,
        endpoint: &str,
        origin: TrustedOrigin,
        slots: Arc<SlotSet>,
        slot: usize,
        verify: impl Fn(&Envelope) -> bool + Send + Sync + 'static,
    ) -> Result<Self, Error> {
        if slot >= slots.len()
            || queue.name().is_fifo()
            || queue.name().as_str() != format!("{}{}", slots.domain(), slot + 1)
            || settings.mode != ListenMode::NativeAck
            || settings.batch_size != 1
            || settings.wait_seconds == 0
            || settings.reassemble_fragments
            || settings.wrapped_sns_topic.is_some()
            || settings.identity_scope.is_some()
            || settings.timing.timeout() * 2
                >= Duration::from_secs(settings.visibility_seconds.into())
        {
            return Err(Error::Configuration);
        }
        Receiver::new(client.clone(), queue.clone(), settings.clone())?;
        let ingress = bus
            .bind_native_ack(
                endpoint,
                origin,
                NativeAckProvider::StandardSqs,
                slots,
                slot,
                verify,
            )
            .map_err(|_| Error::Configuration)?;
        Ok(Self {
            client,
            queue,
            settings,
            ingress,
        })
    }

    /// Register this exact agent with the cluster.
    pub fn agent(&self) -> &str {
        self.ingress.agent()
    }

    /// Attach only after activating the assigned grant. No SDK call occurs
    /// before Host run. The application owns cluster heartbeat and renewal.
    pub fn register(
        self,
        host: &mut Host,
        cluster: Cluster,
        node: Node,
    ) -> Result<(PostgresAgentStart, NativeRetirement), HostError> {
        let retirement = NativeRetirement::default();
        let pending = retirement.clone();
        let agent = self.agent().to_owned();
        let start =
            host.postgres_startable_listener(cluster.clone(), node, &agent, move |lease, _| {
                let binding = self.clone();
                let cluster = cluster.clone();
                let retirement = pending.clone();
                async move {
                    let assigned = binding
                        .ingress
                        .activate(cluster, lease)
                        .await
                        .map_err(|_| ServiceFailure::Transient)?
                        .ok_or(ServiceFailure::Transient)?;
                    let mut receiver =
                        Receiver::new(binding.client, binding.queue, binding.settings)
                            .map_err(|_| ServiceFailure::Permanent)?;
                    // This receiver never escapes. Assigned dispatch authenticates
                    // the original before running any registered application code.
                    receiver.dispatch_verifier = Some(Box::new(|envelope| {
                        envelope
                            .dispatch()
                            .filter(|d| {
                                d.is_resolved()
                                    && d.group().is_some()
                                    && d.partition_key().is_none()
                            })
                            .map(|_| ())
                            .ok_or(Error::Rejected)
                    }));
                    Ok(Listener {
                        receiver,
                        assigned,
                        retirement,
                    })
                }
            })?;
        Ok((start, retirement))
    }
}

struct Listener {
    receiver: Receiver,
    assigned: AssignedNativeAck,
    retirement: NativeRetirement,
}

impl PostgresAgentListener for Listener {
    async fn run(&mut self, stopping: watch::Receiver<bool>) -> Result<(), ServiceFailure> {
        while !*stopping.borrow() {
            self.assigned
                .check()
                .await
                .map_err(|_| ServiceFailure::Transient)?;
            if *stopping.borrow() {
                break;
            }
            // SQS has no persistent consumer. Join the bounded long poll even
            // on graceful stop; leave a late receipt for visibility recovery.
            let mut page = self
                .receiver
                .receive()
                .await
                .map_err(|_| ServiceFailure::Transient)?;
            if *stopping.borrow() {
                break;
            }
            if let Some(mut item) = page.pop() {
                let result = self.process(&mut item).await;
                drop(item);
                self.assigned.settled();
                result.map_err(|_| ServiceFailure::Transient)?;
            }
        }
        Ok(())
    }

    async fn withdraw(self) -> Result<(), ServiceFailure> {
        drop(self.receiver);
        let mut pending = self.retirement.0.lock().await;
        let token = self
            .assigned
            .into_retirement()
            .map_err(|_| ServiceFailure::Permanent)?;
        let token = pending.insert(token);
        token
            .withdraw()
            .await
            .map_err(|_| ServiceFailure::Transient)?;
        *pending = None;
        Ok(())
    }
}

impl Listener {
    async fn process(&mut self, item: &mut Delivery) -> Result<(), Error> {
        let envelope = item.envelope()?.clone();
        let period =
            Duration::from_millis(u64::from(self.receiver.settings.visibility_seconds) * 500);
        let cancellation = Cancellation::new();
        {
            let work = self.assigned.dispatch(envelope, &cancellation);
            tokio::pin!(work);
            loop {
                let expiry = lease_expiry(&item.receipts)?;
                tokio::select! {
                    biased;
                    _ = tokio::time::sleep_until(expiry) => return Err(Error::LeaseLost),
                    result = &mut work => {
                        result.map_err(|_| Error::Rejected)?;
                        break;
                    }
                    _ = tokio::time::sleep_until(expiry - period) => {}
                }
                // Join each heartbeat. Never race a dropped visibility request
                // against a subsequent delete or transfer.
                self.receiver.renew(item).await?;
                if lease_expiry(&item.receipts)? <= expiry {
                    return Err(Error::LeaseLost);
                }
            }
        }
        self.receiver.renew(item).await?;
        self.assigned.check().await.map_err(|_| Error::LeaseLost)?;
        // Cover the entire bounded DeleteMessage call with confirmed visibility.
        if lease_expiry(&item.receipts)? <= Instant::now() + self.receiver.settings.timing.timeout()
        {
            return Err(Error::LeaseLost);
        }
        self.receiver.complete(item).await
    }
}
