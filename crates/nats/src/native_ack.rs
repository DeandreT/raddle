use std::{collections::BTreeMap, future::Future, sync::Arc, time::Duration};

use async_nats::HeaderMap;
use async_nats::jetstream::consumer::AckPolicy;
use futures_util::stream::{FuturesUnordered, StreamExt};
use raddle::sequencing::SlotSet;
use raddle::wire::Envelope;
use raddle_host::{Host, HostError, RestartPolicy, ServiceContext, ServiceFailure};
use tokio::time::{Instant, Interval, MissedTickBehavior, interval_at};

use crate::{
    ConsumerConfig, Error, HeldMessage, JetStream, Position, Provision, Receiver, Source,
    StreamConfig,
};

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
    tenants: Option<TenantAssignment>,
}

struct TenantAssignment {
    claims: BTreeMap<String, String>,
    dead_stream: String,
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
            tenants: None,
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
        self.register(host, name, move |input, _| handler(input))
    }

    /// Trust this endpoint's producers to select among explicit application tenants.
    /// Each pair maps an exact native `tenant-id` value to a handler tenant.
    /// Absence uses the configured source tenant. Unknown or repeated values
    /// (including case variants of the header name) go to the required DLQ.
    /// `dead_stream` must name a different, directly writable stream in the same
    /// account. The worker stream cannot use sources or a mirror, and the DLQ
    /// stream cannot republish. This topology must stay in place while attached.
    /// The second handler argument is the application tenant; `input.source`
    /// remains the configured origin. Envelope headers never select either.
    pub fn attach_with_tenants<F, Fut>(
        mut self,
        host: &mut Host,
        name: &str,
        tenants: &[(&str, &str)],
        dead_stream: &str,
        handler: F,
    ) -> Result<(), HostError>
    where
        F: Fn(NativeMessage, String) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = NativeDisposition> + Send + 'static,
    {
        if self.settings.dead_letter.is_none()
            || self.settings.stream == dead_stream
            || crate::jetstream::stream_name(dead_stream).is_err()
        {
            return Err(HostError::Invalid(
                "tenant mapping requires a separate DLQ stream",
            ));
        }
        self.tenants = Some(TenantAssignment {
            claims: tenant_mapping(tenants)?,
            dead_stream: dead_stream.to_owned(),
        });
        self.register(host, name, move |input, tenant| {
            let tenant = tenant.unwrap_or_else(|| input.source.tenant.clone());
            handler(input, tenant)
        })
    }

    fn register<F, Fut>(self, host: &mut Host, name: &str, handler: F) -> Result<(), HostError>
    where
        F: Fn(NativeMessage, Option<String>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = NativeDisposition> + Send + 'static,
    {
        let listener = Arc::new(self);
        let handler = Arc::new(handler);
        host.external_service(name, RestartPolicy::NEVER, move |context| {
            let listener = Arc::clone(&listener);
            let handler = Arc::clone(&handler);
            async move {
                let config = &listener.settings;
                if let Some(tenants) = &listener.tenants {
                    listener
                        .verify_tenant_topology(&tenants.dead_stream)
                        .await
                        .map_err(|_| ServiceFailure::Permanent)?;
                }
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

    async fn verify_tenant_topology(&self, dead_stream: &str) -> Result<(), Error> {
        let context = &self.jetstream.context;
        tokio::time::timeout(self.jetstream.core.bounds.operation_timeout, async {
            let source = context
                .get_stream(&self.settings.stream)
                .await
                .map_err(|_| Error::Uncertain)?;
            let dead = context
                .get_stream(dead_stream)
                .await
                .map_err(|_| Error::Uncertain)?;
            if !isolated_tenant_dlq(&source.cached_info().config, &dead.cached_info().config) {
                return Err(Error::Invalid("tenant DLQ topology"));
            }
            Ok(())
        })
        .await
        .map_err(|_| Error::Uncertain)?
    }

    async fn run<F, Fut>(
        &self,
        mut receiver: Receiver,
        mut context: ServiceContext,
        handler: &F,
    ) -> Result<(), Error>
    where
        F: Fn(NativeMessage, Option<String>) -> Fut + Sync,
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
        F: Fn(NativeMessage, Option<String>) -> Fut,
        Fut: Future<Output = NativeDisposition>,
    {
        let tenant = if let Some(tenants) = &self.tenants {
            match claimed_tenant(&tenants.claims, delivery.headers()) {
                Ok(tenant) => tenant.map(str::to_owned),
                Err(()) => {
                    delivery.progress().await?;
                    return self
                        .settle(&mut delivery, NativeDisposition::DeadLetter)
                        .await;
                }
            }
        } else {
            None
        };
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
        let disposition = progress_while(&mut delivery, &mut timer, async {
            handler(input, tenant).await
        })
        .await?;
        self.settle(&mut delivery, disposition).await
    }

    async fn settle(
        &self,
        delivery: &mut HeldMessage,
        disposition: NativeDisposition,
    ) -> Result<(), Error> {
        match disposition {
            NativeDisposition::Complete => delivery.complete().await,
            NativeDisposition::Retry(delay) => delivery.retry(delay).await,
            NativeDisposition::Discard => delivery.terminate_without_retention().await,
            NativeDisposition::DeadLetter => {
                if let Some(alias) = &self.settings.dead_letter {
                    let expected_stream = self.tenants.as_ref().map(|t| t.dead_stream.as_str());
                    match delivery.dead_letter_to(alias, expected_stream).await {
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

fn tenant_mapping(entries: &[(&str, &str)]) -> Result<BTreeMap<String, String>, HostError> {
    if entries.is_empty() {
        return Err(HostError::Invalid("tenant mapping requires entries"));
    }
    let mut tenants = BTreeMap::new();
    for &(claim, tenant) in entries {
        if crate::config::name(claim).is_err()
            || crate::config::name(tenant).is_err()
            || tenants.insert(claim.into(), tenant.into()).is_some()
        {
            return Err(HostError::Invalid("invalid or duplicate tenant mapping"));
        }
    }
    Ok(tenants)
}

fn isolated_tenant_dlq(source: &StreamConfig, dead: &StreamConfig) -> bool {
    // The publish expectation protects direct delivery after subject rewrites.
    // Block server-side forwarding paths that could bypass that expectation.
    source.name != dead.name
        && source.mirror.is_none()
        && source.sources.as_ref().is_none_or(Vec::is_empty)
        && dead.mirror.is_none()
        && dead.republish.is_none()
}

fn claimed_tenant<'a>(
    tenants: &'a BTreeMap<String, String>,
    headers: Option<&HeaderMap>,
) -> Result<Option<&'a str>, ()> {
    let Some(headers) = headers else {
        return Ok(None);
    };
    let mut claims = headers.iter().filter(|(name, _)| {
        let name: &str = name.as_ref();
        name.eq_ignore_ascii_case("tenant-id")
    });
    let Some((_, values)) = claims.next() else {
        return Ok(None);
    };
    if claims.next().is_some() || values.len() != 1 {
        return Err(());
    }
    tenants
        .get(values[0].as_str())
        .map(|s| Some(s.as_str()))
        .ok_or(())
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tenant_claims_are_exact_or_absent_and_ambiguous_claims_are_rejected() {
        let tenants = BTreeMap::from([("blue".into(), "north-app".into())]);
        assert_eq!(claimed_tenant(&tenants, None), Ok(None));
        let mut headers = HeaderMap::new();
        headers.insert("tenant", "blue");
        assert_eq!(claimed_tenant(&tenants, Some(&headers)), Ok(None));
        headers.insert("Tenant-Id", "blue");
        assert_eq!(
            claimed_tenant(&tenants, Some(&headers)),
            Ok(Some("north-app"))
        );
        headers.append("Tenant-Id", "blue");
        assert_eq!(claimed_tenant(&tenants, Some(&headers)), Err(()));

        let mut headers = HeaderMap::new();
        headers.insert("tenant-id", "blue");
        headers.append("TENANT-ID", "blue");
        assert_eq!(claimed_tenant(&tenants, Some(&headers)), Err(()));
        for value in ["", "Blue", "south"] {
            let mut headers = HeaderMap::new();
            headers.insert("tenant-id", value);
            assert_eq!(claimed_tenant(&tenants, Some(&headers)), Err(()));
        }
    }

    #[test]
    fn tenant_mapping_rejects_a_dlq_the_listener_can_consume() {
        use async_nats::jetstream::stream::Source as StreamSource;

        let mut worker = StreamConfig {
            name: "orders".into(),
            ..Default::default()
        };
        let mut dead = StreamConfig {
            name: "orders-dead".into(),
            ..Default::default()
        };
        assert!(isolated_tenant_dlq(&worker, &dead));
        assert!(!isolated_tenant_dlq(&worker, &worker));
        let source = StreamSource {
            name: dead.name.clone(),
            ..Default::default()
        };
        worker.sources = Some(vec![source.clone()]);
        assert!(!isolated_tenant_dlq(&worker, &dead));
        worker.sources = None;
        worker.mirror = Some(source);
        assert!(!isolated_tenant_dlq(&worker, &dead));
        worker.mirror = None;
        dead.republish = Some(
            serde_json::from_value(serde_json::json!({
                "src": "orders.dead", "dest": "orders.live", "headers_only": false
            }))
            .unwrap_or_else(|error| panic!("invalid fixture: {error}")),
        );
        assert!(!isolated_tenant_dlq(&worker, &dead));

        assert!(tenant_mapping(&[("blue", "north-app")]).is_ok());
        assert!(tenant_mapping(&[]).is_err());
        assert!(tenant_mapping(&[("blue", "north"), ("blue", "south")]).is_err());
        assert!(tenant_mapping(&[("", "north")]).is_err());
        assert!(tenant_mapping(&[("blue", "")]).is_err());
    }
}
