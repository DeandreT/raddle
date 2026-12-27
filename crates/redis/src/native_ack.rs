use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use futures_util::stream::{FuturesUnordered, StreamExt};
use raddle::sequencing::SlotSet;
use raddle::wire::Envelope;
use raddle_host::{Host, HostError, RestartPolicy, ServiceContext, ServiceFailure};
use tokio::time::{Instant, Interval, MissedTickBehavior, interval_at};

use crate::{Broker, Error, GroupStart, HeldMessage, Ownership, Receiver, Source, config};

const READ_WAIT: Duration = Duration::from_millis(100);

/// A single hosted consumer's Redis group and bounded execution lanes.
pub struct NativeAckSettings {
    /// Configured broker alias for the source stream.
    pub stream: String,
    /// Native Redis consumer group.
    pub consumer_group: String,
    /// Trusted application-owned source binding.
    pub source: Source,
    /// Whether the listener may create the stream and group.
    pub ownership: Ownership,
    /// Initial cursor when the group does not exist.
    pub start: GroupStart,
    /// Number of process-local sequential slots, from 1 to 128.
    pub lanes: u16,
    /// Idle threshold for reclaim and basis for queued/running progress.
    pub reclaim_after: Duration,
}

/// Input to the awaited handler, with origin assigned by the listener.
pub struct NativeMessage {
    /// Validated canonical wire envelope.
    pub envelope: Envelope,
    /// Configured source, independent of message headers.
    pub source: Source,
    /// Native stream entry ID, unchanged by reclaim.
    pub entry_id: String,
    /// Native delivery generation as reported by Redis.
    pub attempt: usize,
}

/// What to do with the original after the handler returns.
pub enum NativeDisposition {
    /// Acknowledge this original after successful handling.
    Complete,
    /// Leave the original pending for native reclaim, without copying or ACKing.
    Retry,
}

/// A hosted, database-free Redis Streams receiver and its local execution slots.
pub struct NativeAck {
    broker: Broker,
    settings: NativeAckSettings,
    slots: Arc<SlotSet>,
    window: usize,
}

impl Broker {
    /// Configures an explicit NativeAck listener without opening a consumer.
    ///
    /// All deliveries for a logical group must go to one active registration
    /// for cross-host exclusion. Redis consumer groups and lease fencing alone
    /// cannot enforce that placement. Use a dedicated Redis read connection.
    pub fn native_ack(&self, settings: NativeAckSettings) -> Result<NativeAck, Error> {
        if !self.routes.contains_key(&settings.stream) {
            return Err(Error::Invalid("unknown alias"));
        }
        config::name(&settings.consumer_group)?;
        settings.source.validate()?;
        if !(1..=128).contains(&settings.lanes)
            || !(Duration::from_secs(1)..=Duration::from_secs(86_400))
                .contains(&settings.reclaim_after)
            || settings.reclaim_after <= self.config.timeout * 3
        {
            return Err(Error::Invalid("native ack execution bounds"));
        }
        let lanes = usize::from(settings.lanes);
        let slots = SlotSet::new(&settings.source.endpoint, lanes).map_err(Error::Invalid)?;
        Ok(NativeAck {
            broker: self.clone(),
            settings,
            slots,
            window: (2 * lanes).min(usize::from(self.config.prefetch)),
        })
    }
}

impl NativeAck {
    /// Registers an external service on the Host. The factory sets up the
    /// group on the caller's existing connection when external startup is
    /// enabled. Only admitted deliveries are drained on shutdown.
    ///
    /// Same-group handlers in this registration cannot overlap. Distinct groups
    /// can map to the same slot. Recovery order is best effort, and lease loss
    /// prevents settlement but cannot undo effects a handler has already made.
    /// An unmappable entry remains pending for repair or an operator-owned DLQ.
    pub fn attach<F, Fut>(self, host: &mut Host, name: &str, handler: F) -> Result<(), HostError>
    where
        F: Fn(NativeMessage) -> Fut + Sync + Send + 'static,
        Fut: Future<Output = NativeDisposition> + Send + 'static,
    {
        let listener = Arc::new(self);
        let handler = Arc::new(handler);
        host.external_service(name, RestartPolicy::NEVER, move |context| {
            let listener = Arc::clone(&listener);
            let handler = Arc::clone(&handler);
            async move {
                let settings = &listener.settings;
                let receiver = listener
                    .broker
                    .receiver(
                        &settings.stream,
                        &settings.consumer_group,
                        settings.source.clone(),
                        settings.ownership,
                        settings.start,
                    )
                    .await
                    .map_err(|_| ServiceFailure::Permanent)?;
                listener
                    .run(receiver, context, handler.as_ref())
                    .await
                    .map_err(|_| ServiceFailure::Permanent)
            }
        })
    }

    async fn run<F, Fut>(
        &self,
        mut receiver: Receiver,
        mut context: ServiceContext,
        handler: &F,
    ) -> Result<(), Error>
    where
        F: Fn(NativeMessage) -> Fut + Sync,
        Fut: Future<Output = NativeDisposition> + Send,
    {
        let mut reading = true;
        let mut jobs = FuturesUnordered::new();
        context.set_ready(true);
        while reading || !jobs.is_empty() {
            let remaining = self.window - jobs.len();
            tokio::select! {
                biased;
                () = context.cancelled(), if reading => {
                    reading = false;
                    context.set_ready(false);
                }
                Some(done) = jobs.next(), if !jobs.is_empty() => {
                    match done {
                        Ok(()) | Err(Error::Lost) => {}
                        Err(error) => return Err(error),
                    }
                }
                page = receiver.receive(remaining.max(1), READ_WAIT, self.settings.reclaim_after),
                    if reading && remaining != 0 =>
                {
                    for delivery in page? {
                        jobs.push(self.process(delivery, handler));
                    }
                }
            }
        }
        Ok(())
    }

    async fn process<F, Fut>(&self, mut delivery: HeldMessage, handler: &F) -> Result<(), Error>
    where
        F: Fn(NativeMessage) -> Fut,
        Fut: Future<Output = NativeDisposition>,
    {
        let Ok(envelope) = delivery.decode() else {
            return Ok(());
        };
        if envelope.require_plaintext().is_err() {
            return Ok(());
        }
        let source = delivery.source().clone();
        let group = envelope.dispatch().and_then(|dispatch| dispatch.group());
        let slot = self.slots.slot(&source.tenant, group, envelope.id());
        let mut released = self.slots.subscribe();
        let acquire = async {
            loop {
                if let Some(lease) = self.slots.try_reserve(slot) {
                    return Ok::<_, Error>(lease);
                }
                released.changed().await.map_err(|_| Error::Lost)?;
            }
        };
        let period = self.settings.reclaim_after / 3;
        let mut timer = interval_at(Instant::now() + period, period);
        timer.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let _lease = with_progress(&mut delivery, &mut timer, acquire).await??;
        // A permit grants local execution only. Check the live broker receipt
        // immediately before handing the message to application code.
        delivery.progress().await?;
        let input = NativeMessage {
            envelope,
            source,
            entry_id: delivery.id().to_owned(),
            attempt: delivery.attempt(),
        };
        let outcome =
            with_progress(&mut delivery, &mut timer, async { handler(input).await }).await?;
        if matches!(outcome, NativeDisposition::Complete) {
            delivery.complete().await?;
        }
        Ok(())
    }
}

async fn with_progress<T>(
    delivery: &mut HeldMessage,
    timer: &mut Interval,
    work: impl Future<Output = T>,
) -> Result<T, Error> {
    tokio::pin!(work);
    loop {
        tokio::select! {
            output = &mut work => return Ok(output),
            _ = timer.tick() => delivery.progress().await?,
        }
    }
}
