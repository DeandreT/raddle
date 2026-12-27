use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use async_nats::jetstream::consumer::AckPolicy;
use futures_util::stream::{FuturesUnordered, StreamExt};
use raddle::sequencing::SlotSet;
use raddle::wire::Envelope;
use raddle_host::{Host, HostError, RestartPolicy, ServiceContext, ServiceFailure};
use tokio::time::{Instant, Interval, MissedTickBehavior, interval_at};

use crate::{ConsumerConfig, Error, HeldMessage, JetStream, Position, Provision, Receiver, Source};

const READ_WAIT: Duration = Duration::from_millis(100);
const DEAD_LETTER_RETRY: Duration = Duration::from_secs(5);

/// Application-owned JetStream pull consumer and local native-ack window.
pub struct NativeAckSettings {
    /// Name of the configured stream.
    pub stream: String,
    /// Explicit-ack native pull consumer. Zero `max_ack_pending` requests
    /// twice the number of local lanes; a positive override must cover them.
    /// Zero `ack_wait` selects the 30-second JetStream default.
    pub consumer: ConsumerConfig,
    /// Whether the native consumer may be created or changed.
    pub provision: Provision,
    /// Trusted account, tenant and endpoint, independent of received headers.
    pub source: Source,
    /// Process-local sequential slots, from 1 to 128.
    pub lanes: u16,
    /// Maximum time held unsettled, including time spent waiting in a lane.
    pub max_extension: Duration,
    /// Optional configured publication alias for terminal failure copies.
    pub dead_letter: Option<String>,
}

/// Validated application input for an awaited native-ack handler.
pub struct NativeMessage {
    /// Original validated wire envelope.
    pub envelope: Envelope,
    /// Application-configured origin.
    pub source: Source,
    /// Broker stream sequence and current delivery attempt.
    pub position: Position,
}

/// How the hosted listener settles one delivery after its handler returns.
#[non_exhaustive]
pub enum NativeDisposition {
    /// Confirm acknowledgement of a successfully handled original.
    Complete,
    /// Ask JetStream to redeliver the original, optionally after a bounded delay.
    Retry(Option<Duration>),
    /// Confirm a native failure copy and then terminate. A failed copy leaves
    /// the original eligible for retry. With no destination, warn and terminate.
    DeadLetter,
    /// Explicitly terminate without retaining a copy.
    Discard,
}

/// Hosted JetStream receiver holding broker custody through bounded local work.
pub struct NativeAck {
    jetstream: JetStream,
    settings: NativeAckSettings,
    slots: Arc<SlotSet>,
    window: usize,
}

impl JetStream {
    /// Prepares a native-ack registration. Core NATS has no equivalent API
    /// because it cannot retain or renew a delivery. Verify never mutates a
    /// mismatched external consumer.
    pub fn native_ack(&self, mut settings: NativeAckSettings) -> Result<NativeAck, Error> {
        crate::jetstream::stream_name(&settings.stream)?;
        settings.source.validate()?;
        let lanes = settings.lanes;
        if settings.consumer.max_ack_pending == 0 {
            settings.consumer.max_ack_pending = i64::from(lanes) * 2;
        }
        if settings.consumer.ack_wait.is_zero() {
            settings.consumer.ack_wait = Duration::from_secs(30);
        }
        let ack_wait = settings.consumer.ack_wait;
        if !(1..=128).contains(&lanes)
            || settings.consumer.ack_policy != AckPolicy::Explicit
            || !(i64::from(lanes)..=i64::from(self.core.bounds.prefetch))
                .contains(&settings.consumer.max_ack_pending)
            || ack_wait <= self.core.bounds.operation_timeout * 2
            || ack_wait > Duration::from_secs(3600)
            || !(ack_wait..=Duration::from_secs(86_400)).contains(&settings.max_extension)
            || !settings.consumer.backoff.is_empty()
            || settings.consumer.headers_only
        {
            return Err(Error::Invalid("native acknowledgement bounds"));
        }
        if let Some(alias) = settings.dead_letter.as_ref()
            && !self.core.routes.contains_key(alias)
        {
            return Err(Error::Invalid("DLQ alias"));
        }
        let slots =
            SlotSet::new(&settings.source.endpoint, usize::from(lanes)).map_err(Error::Invalid)?;
        let window = settings.consumer.max_ack_pending as usize;
        Ok(NativeAck {
            jetstream: self.clone(),
            settings,
            slots,
            window,
        })
    }
}

impl NativeAck {
    /// Registers an external service on the Host. The factory sets up the pull
    /// consumer on the caller's existing connection when external startup is
    /// enabled. During cooperative stop, only admitted work is drained.
    /// Group exclusion is local to this registration; the broker does not
    /// assign groups to hosts. A lost lease
    /// prevents local settlement but cannot undo application effects.
    pub fn attach<F, Fut>(self, host: &mut Host, name: &str, handler: F) -> Result<(), HostError>
    where
        F: Fn(NativeMessage) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = NativeDisposition> + Send + 'static,
    {
        let listener = Arc::new(self);
        let handler = Arc::new(handler);
        host.external_service(name, RestartPolicy::NEVER, move |context| {
            let listener = Arc::clone(&listener);
            let handler = Arc::clone(&handler);
            async move {
                let config = &listener.settings;
                let receiver = listener
                    .jetstream
                    .receiver(
                        &config.stream,
                        config.consumer.clone(),
                        config.provision,
                        config.source.clone(),
                        config.max_extension,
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
        let mut read_error = None;
        let mut jobs = FuturesUnordered::new();
        context.set_ready(true);
        while reading || !jobs.is_empty() {
            let available = self.window - jobs.len();
            if !reading || available == 0 {
                tokio::select! {
                    biased;
                    () = context.cancelled(), if reading => { reading = false; context.set_ready(false); }
                    Some(result) = jobs.next() => self.record_settlement(result),
                }
                continue;
            }
            let pull = receiver.receive(available, READ_WAIT);
            tokio::pin!(pull);
            // Keep this pull alive across other jobs completing. Dropping a
            // pending pull may deliver briefly into a retired reply inbox.
            let page = loop {
                tokio::select! {
                    biased;
                    () = context.cancelled() => { break None; }
                    Some(result) = jobs.next(), if !jobs.is_empty() => self.record_settlement(result),
                    result = &mut pull => { break Some(result); }
                }
            };
            match page {
                Some(Ok(deliveries)) => {
                    for delivery in deliveries {
                        jobs.push(self.process(delivery, handler));
                    }
                }
                Some(Err(error)) => {
                    read_error = Some(error);
                    reading = false;
                    context.set_ready(false);
                }
                None => {
                    reading = false;
                    context.set_ready(false);
                }
            }
        }
        read_error.map_or(Ok(()), Err)
    }

    fn record_settlement(&self, result: Result<(), Error>) {
        if let Err(error) = result {
            tracing::debug!(endpoint = self.settings.source.endpoint, %error, "JetStream delivery was not confirmed settled");
        }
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
        // Pull timing is conservative. Renew once before waiting for a lane,
        // then keep queued and executing work inside the same lease budget.
        delivery.progress().await?;
        let source = delivery.source().clone();
        let group = envelope.dispatch().and_then(|metadata| metadata.group());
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
        let period = self.settings.consumer.ack_wait / 2;
        let mut timer = interval_at(Instant::now() + period, period);
        timer.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let _lease = progress_while(&mut delivery, &mut timer, acquire).await??;
        delivery.progress().await?;
        timer.reset();
        let input = NativeMessage {
            envelope,
            source,
            position: delivery.position().clone(),
        };
        match progress_while(&mut delivery, &mut timer, async { handler(input).await }).await? {
            NativeDisposition::Complete => delivery.complete().await,
            NativeDisposition::Retry(delay) => delivery.retry(delay).await,
            NativeDisposition::Discard => delivery.terminate_without_retention().await,
            NativeDisposition::DeadLetter => {
                if let Some(alias) = &self.settings.dead_letter {
                    match delivery.dead_letter(alias).await {
                        Ok(_) => Ok(()),
                        Err(error) => {
                            // A failed copy can be retried. Once termination was
                            // attempted, its outcome may be unknown.
                            if delivery.is_owned() {
                                delivery.retry(Some(DEAD_LETTER_RETRY)).await?;
                            }
                            Err(error)
                        }
                    }
                } else {
                    tracing::warn!(
                        endpoint = self.settings.source.endpoint,
                        "JetStream dead-letter action has no configured destination; original will be terminated without a copy"
                    );
                    delivery.terminate_without_retention().await
                }
            }
        }
    }
}

async fn progress_while<T>(
    delivery: &mut HeldMessage,
    timer: &mut Interval,
    work: impl Future<Output = T>,
) -> Result<T, Error> {
    tokio::pin!(work);
    loop {
        tokio::select! {
            biased;
            _ = timer.tick() => delivery.progress().await?,
            result = &mut work => return Ok(result),
        }
    }
}
