use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use futures_util::stream::{self, FuturesUnordered, StreamExt};
use raddle::transport::Transport;
use raddle::wire::WireMessage;
use raddle_host::{Host, HostError, RestartPolicy, ServiceContext, ServiceFailure};
use raddle_postgres::grouping::{Grouping, Mode};
use raddle_postgres::{Claim, DeliveryKind, Error, FailureDisposition, RetryPolicy, Scope, Store};
use tokio::sync::{Mutex, watch};
use tracing::{Instrument, Span};

use crate::scoped::{self, Failure, Flush, ScopedHandler};
use crate::tracking::ActivityKind;
use crate::{BoxFuture, Cancellation, ExceptionHooks, MessageContext, TrustedOrigin};

mod faults;
pub use faults::DurableFaultRoutes;

type Handler = Box<
    dyn for<'a> Fn(
            Scope<'static>,
            MessageContext,
            &'a mut (dyn FnMut(&MessageContext) + Send),
        ) -> BoxFuture<'a, Result<(), LegacyFailure>>
        + Send
        + Sync,
>;

enum LegacyFailure {
    Classified(FailureDisposition),
    Uncertain,
    Infrastructure(Error),
}
type PolicyHandler = Box<
    dyn for<'a> Fn(
            Scope<'static>,
            MessageContext,
            tokio::time::Instant,
            &'a Claim,
            &'a mut (dyn FnMut(&MessageContext) + Send),
        ) -> BoxFuture<'a, Result<(), crate::policy::AttemptFailure>>
        + Send
        + Sync,
>;

#[derive(Clone, Copy)]
pub(crate) struct SettledFailure<'a> {
    pub(crate) envelope: &'a raddle::wire::Envelope,
    pub(crate) tenant: &'a str,
    pub(crate) source: &'a str,
    pub(crate) handling: u64,
    pub(crate) disposition: raddle_policies::FailureDisposition,
    pub(crate) error: &'a (dyn std::error::Error + Send + Sync + 'static),
}

type PublishFault = Box<dyn for<'a> Fn(SettledFailure<'a>) -> BoxFuture<'a, ()> + Send + Sync>;

pub(crate) enum FaultDelivery {
    BestEffort(PublishFault),
    Durable(faults::PrepareFault),
}

pub(crate) struct NotifyFault {
    pub(crate) enabled: bool,
    pub(crate) is_handler_error: fn(&(dyn std::error::Error + 'static)) -> bool,
    pub(crate) delivery: FaultDelivery,
}

pub(crate) struct PolicyRegistration {
    pub(crate) handler: PolicyHandler,
    pub(crate) fault: Option<NotifyFault>,
    pub(crate) replay: raddle_policies::ReplaySafety,
    exception_hooks: bool,
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum ClaimOutcome {
    Completed,
    Quarantined,
    FailureRecorded,
    Recoverable,
    // Custody is retained, but no success or automatic retry is authorized.
    UncertainRetained,
    OwnershipLost,
}

/// Idempotent pause/resume of one durable receiving block, not the entire store.
#[derive(Clone)]
pub struct DurableControl(watch::Sender<bool>);
impl DurableControl {
    /// Stops new claims; active root transactions finish their current attempt.
    pub fn pause(&self) {
        self.0.send_replace(true);
    }
    /// Resumes claims without starting another worker.
    pub fn resume(&self) {
        self.0.send_replace(false);
    }
    /// Explicit receiving pause state.
    pub fn is_paused(&self) -> bool {
        *self.0.borrow()
    }
}

/// One named durable queue and typed handler registry. Independent subscriptions
/// never steal each other's leases. All business writes, inbox completion and
/// returned outbox/local child intents commit on the same SQLx connection.
pub struct DurableEndpoint {
    pub(crate) store: Store,
    pub(crate) name: String,
    handlers: BTreeMap<(String, u32), Handler>,
    policy: RetryPolicy,
    timeout: Duration,
    pub(crate) lease_timeout: Duration,
    parallelism: u32,
    pub(crate) control: DurableControl,
    receiving: Mutex<()>,
    pub(crate) bus: Option<crate::MessageBus>,
    pub(crate) policies: Option<crate::EndpointPolicies>,
    pub(crate) policy_handlers: BTreeMap<(String, u32), PolicyRegistration>,
    pub(crate) started: tokio::time::Instant,
    pub(crate) unknown: Mutex<raddle_policies::UnknownMessageHandler>,
    pub(crate) capture_frozen: bool,
    pub(crate) grouping: Option<Grouping>,
    trace_attempts: bool,
    failure_trace: crate::AttemptFailureTrace,
}

impl DurableEndpoint {
    /// Creates an endpoint with separate claim/execution admission. The global
    /// worker retry policy does not replace its 60s default handler deadline.
    pub fn new(
        store: Store,
        name: &str,
        parallelism: u32,
        policy: RetryPolicy,
    ) -> Result<Self, Error> {
        raddle::SubscriptionName::try_new(name)
            .map_err(|_| Error::Invalid("invalid endpoint name"))?;
        if !(1..=256).contains(&parallelism) {
            return Err(Error::Invalid("invalid endpoint parallelism"));
        }
        Ok(Self {
            store,
            name: name.to_owned(),
            handlers: BTreeMap::new(),
            policy,
            timeout: Duration::from_secs(60),
            lease_timeout: Duration::from_secs(60),
            parallelism,
            control: DurableControl(watch::channel(false).0),
            receiving: Mutex::new(()),
            bus: None,
            policies: None,
            policy_handlers: BTreeMap::new(),
            started: tokio::time::Instant::now(),
            unknown: Mutex::new(
                raddle_policies::UnknownMessageHandler::new(Default::default(), Default::default())
                    .map_err(|_| Error::Invalid("invalid unknown-message options"))?,
            ),
            grouping: None,
            capture_frozen: false,
            trace_attempts: false,
            failure_trace: crate::AttemptFailureTrace::Off,
        })
    }
    /// Sets the global pre-commit budget before typed handlers are registered.
    pub fn timeout(&mut self, timeout: Duration) -> Result<(), Error> {
        if !self.handlers.is_empty()
            || !self.policy_handlers.is_empty()
            || timeout < Duration::from_millis(1)
            || timeout > Duration::from_secs(3600)
        {
            return Err(Error::Invalid("invalid or late endpoint timeout"));
        }
        self.timeout = timeout;
        self.lease_timeout = timeout;
        Ok(())
    }
    /// Controls one receiving block; repeated pause/resume never creates workers.
    pub fn control(&self) -> DurableControl {
        self.control.clone()
    }

    /// Joins a PostgreSQL sequencing domain. Configure after selecting optional
    /// typed policies and enroll the resulting subscription on the bus.
    pub fn partitioned(&mut self, domain: &str, slots: usize) -> Result<(), Error> {
        if self.capture_frozen {
            return Err(Error::Invalid("unknown JSON inventory already registered"));
        }
        if self.grouping.is_some() {
            return Err(Error::Invalid("duplicate durable grouping"));
        }
        if self.policy_handlers.values().any(|entry| {
            matches!(
                entry.fault.as_ref().map(|fault| &fault.delivery),
                Some(FaultDelivery::Durable(_))
            )
        }) {
            return Err(Error::Invalid("durable faults require ordinary custody"));
        }
        if self
            .policy_handlers
            .values()
            .any(|entry| entry.exception_hooks)
        {
            return Err(Error::Invalid(
                "exception hooks require ordinary durable custody",
            ));
        }
        let mode = if self.policies.is_some() {
            Mode::Policy
        } else {
            Mode::Direct
        };
        self.grouping = Some(Grouping::new(domain, slots, mode)?);
        Ok(())
    }

    pub(crate) fn contracts(&self) -> impl Iterator<Item = &(String, u32)> {
        self.handlers.keys().chain(self.policy_handlers.keys())
    }

    /// Binds the same frozen application routes used for durable admission.
    /// Handlers can return `context.returned(...)` instead of assembling aliases.
    /// Typed tracking waits observe committed completion and persisted terminal
    /// failure of decoded handlers. Policy retries are recorded after they are
    /// committed to the queue tail and do not satisfy the wait.
    pub fn message_bus(&mut self, bus: crate::MessageBus) {
        self.bus = Some(bus);
    }

    /// Enables a tracing span and phase events for each admitted handler attempt.
    /// This records custody identity and validated trace IDs, but never a message
    /// body, arbitrary header, error text, or stack trace.
    pub fn trace_attempts(&mut self, enabled: bool) {
        self.trace_attempts = enabled;
    }

    /// Emit parentless `raddle_messaging::attempt_failure` events for failed
    /// registered attempts, including typed decoding and each inline retry.
    /// Independent of [`Self::trace_attempts`]; enabling this alone creates no
    /// identity-bearing span. Cancellation and failures after commit are excluded.
    pub fn trace_attempt_failures(&mut self, mode: crate::AttemptFailureTrace) {
        self.failure_trace = mode;
    }

    pub(crate) fn attempt_span(&self, context: &mut MessageContext) -> Span {
        context.failure_trace = self.failure_trace;
        if !self.trace_attempts {
            return Span::none();
        }
        context.enable_durable_attempt_trace();
        crate::attempt_telemetry::span(&self.name, context)
    }

    /// Opts this subscription into policy-owned retry budgets, instead of the
    /// legacy Delivery maximum/backoff. Configure before registering handlers;
    /// never run a legacy worker against the same subscription.
    /// Receive circuits require parallelism one; unsupported concurrent probe
    /// ownership is rejected rather than approximated.
    pub fn policies(&mut self, mut policies: crate::EndpointPolicies) -> Result<(), Error> {
        if !self.handlers.is_empty() || self.policies.is_some() || self.grouping.is_some() {
            return Err(Error::Invalid("late or duplicate endpoint policies"));
        }
        if self.parallelism > 1 && policies.admission.get_mut().circuit.is_some() {
            return Err(Error::Invalid(
                "durable receive circuit requires sequential endpoint",
            ));
        }
        self.policies = Some(policies);
        Ok(())
    }
    /// Configures policy-endpoint missing-handler observers and terminal
    /// disposition. Legacy endpoints keep their existing quarantine behavior.
    pub fn unknown_messages(
        &mut self,
        unknown: raddle_policies::UnknownMessageHandler,
    ) -> Result<(), Error> {
        if self.capture_frozen {
            return Err(Error::Invalid("unknown JSON inventory already registered"));
        }
        if self.policies.is_none() {
            return Err(Error::Invalid(
                "unknown-message options require policy endpoint",
            ));
        }
        *self.unknown.get_mut() = unknown;
        Ok(())
    }

    /// Registers a concrete error type for policy filtering. Every failed
    /// attempt rolls SQL back and joins OnException/Finally/disposal before any
    /// retry decision. Explicit replay safety must also cover external effects.
    pub fn handle_policy<M, H>(
        &mut self,
        handler: Arc<H>,
        flush: Arc<dyn Flush>,
        replay: raddle_policies::ReplaySafety,
    ) -> Result<(), Error>
    where
        M: WireMessage,
        H: ScopedHandler<M>,
    {
        self.register_policy::<M, H>(handler, flush, replay, None, None)
    }

    /// Opts a typed handler into one best-effort `Fault<M>` send after committed
    /// dead-letter, selected discard, or committed ordinary inline retry expiry.
    /// `enabled` includes expiry even when `include_discard` is false.
    /// No error text is copied. Publication
    /// failure or timeout cannot reopen custody; delivery is not guaranteed.
    /// `Fault::source` identifies this receiving endpoint, not the original sender.
    pub fn handle_policy_with_faults<M, H, T>(
        &mut self,
        handler: Arc<H>,
        flush: Arc<dyn Flush>,
        replay: raddle_policies::ReplaySafety,
        destination: &str,
        transport: T,
        options: raddle_policies::FaultOptions,
    ) -> Result<(), Error>
    where
        M: WireMessage,
        H: ScopedHandler<M>,
        T: Transport + 'static,
    {
        self.handle_policy_with_labeled_faults::<M, H, T>(
            handler,
            flush,
            replay,
            destination,
            transport,
            options,
            crate::FaultLabels::unlabeled(),
        )
    }

    /// Like [`Self::handle_policy_with_faults`], with stable public labels for
    /// the handler error and up to nine nested causes. The mapping is consumed
    /// at registration. `Fault::source` is the receiving endpoint name, even
    /// when the original sender differs. Message data and application headers remain
    /// visible to subscribers. Serialized jobs expired before dispatch have no
    /// handler error and never trigger deserialization for a notification.
    #[allow(clippy::too_many_arguments)]
    pub fn handle_policy_with_labeled_faults<M, H, T>(
        &mut self,
        handler: Arc<H>,
        flush: Arc<dyn Flush>,
        replay: raddle_policies::ReplaySafety,
        destination: &str,
        transport: T,
        options: raddle_policies::FaultOptions,
        labels: crate::FaultLabels<H::Error>,
    ) -> Result<(), Error>
    where
        M: WireMessage,
        H: ScopedHandler<M>,
        T: Transport + 'static,
    {
        use raddle_policies::{AttemptCounters, FailureOrigin, Fault};

        if matches!(
            M::NAME,
            "raddle.fault" | raddle_postgres::HandlerFault::NAME
        ) {
            return Err(Error::Invalid("recursive policy fault"));
        }
        raddle::SubscriptionName::try_new(destination)
            .map_err(|_| Error::Invalid("invalid fault destination"))?;
        let destination = destination.to_owned();
        let transport = Arc::new(transport);
        let labels = Arc::new(labels);
        let publish: PublishFault = Box::new(move |failure| {
            let labels = Arc::clone(&labels);
            let transport = transport.clone();
            let destination = destination.clone();
            Box::pin(async move {
                if !failure.error.is::<H::Error>()
                    || !options.should_emit(
                        failure.disposition,
                        FailureOrigin::Handler,
                        false,
                        failure.envelope,
                    )
                {
                    return;
                }
                let notification = Fault::<M>::from_envelope(
                    failure.envelope,
                    AttemptCounters {
                        handling: failure.handling,
                        sending: 0,
                    },
                    Utc::now().timestamp_millis(),
                    failure.source.to_owned(),
                    Some(failure.tenant.to_owned()),
                    failure.disposition,
                    labels.capture(failure.error),
                )
                .and_then(|fault| raddle::wire::Envelope::encode(&fault))
                .and_then(|envelope| {
                    envelope.with_header(raddle_postgres::AUTO_PUBLISHED.into(), "true".into())
                });
                if let Ok(envelope) = notification
                    && transport
                        .publish_scoped(&destination, Some(failure.tenant), &envelope)
                        .await
                        .is_ok()
                {
                    return;
                }
                tracing::warn!(message_id = %failure.envelope.id(), "terminal policy fault failed");
            })
        });
        let notify = NotifyFault {
            enabled: options.enabled,
            is_handler_error: |error| error.is::<H::Error>(),
            delivery: FaultDelivery::BestEffort(publish),
        };
        self.register_policy::<M, H>(handler, flush, replay, None, Some(notify))
    }

    /// Registers ordered, typed application-error hooks on an ordinary
    /// policy endpoint. A match completes the original claim and commits its
    /// outgoing intents after the failed handler has rolled back and joined
    /// cleanup. If no hook matches, the ordinary retry policy still applies.
    pub fn handle_policy_with_exception_hooks<M, H>(
        &mut self,
        handler: Arc<H>,
        flush: Arc<dyn Flush>,
        replay: raddle_policies::ReplaySafety,
        hooks: ExceptionHooks<H::Error>,
    ) -> Result<(), Error>
    where
        M: WireMessage,
        H: ScopedHandler<M>,
    {
        if self.grouping.is_some() {
            return Err(Error::Invalid(
                "exception hooks require ordinary durable custody",
            ));
        }
        self.register_policy::<M, H>(handler, flush, replay, Some(Arc::new(hooks)), None)
    }

    fn register_policy<M, H>(
        &mut self,
        handler: Arc<H>,
        flush: Arc<dyn Flush>,
        replay: raddle_policies::ReplaySafety,
        hooks: Option<Arc<ExceptionHooks<H::Error>>>,
        fault: Option<NotifyFault>,
    ) -> Result<(), Error>
    where
        M: WireMessage,
        H: ScopedHandler<M>,
    {
        let key = (M::NAME.to_owned(), M::VERSION);
        raddle::routing::WireMessageType::of::<M>()
            .map_err(|_| Error::Invalid("invalid wire contract"))?;
        if self.capture_frozen
            || self.policies.is_none()
            || replay == raddle_policies::ReplaySafety::AtLeastOnceSend
            || self.policy_handlers.contains_key(&key)
            || self.policy_handlers.len() >= 1024
        {
            return Err(Error::Invalid("missing policies or duplicate handler"));
        }
        let store = self.store.clone();
        self.policy_handlers.insert(
            key,
            PolicyRegistration {
                fault,
                replay,
                exception_hooks: hooks.is_some(),
                handler: Box::new(move |scope, context, deadline, claim, on_decoded| {
                    let handler = Arc::clone(&handler);
                    let flush = Arc::clone(&flush);
                    let recovery = hooks
                        .as_ref()
                        .map(|hooks| {
                            // Recovery retains a clone made before run_inner
                            // consumes the registered attempt's failure mode.
                            let mut recovery_context = context.clone();
                            recovery_context.failure_trace = crate::AttemptFailureTrace::Off;
                            (
                                Arc::clone(hooks),
                                store.clone(),
                                recovery_context,
                                Arc::clone(&flush),
                            )
                        });
                    Box::pin(async move {
                        let result = scoped::run_strict::<M, H>(
                            handler, scope, context, deadline, flush, on_decoded,
                        )
                        .await
                        .map(|_| ());
                        if let (Err(Failure::Handler(error)), Some((hooks, store, context, flush))) =
                            (&result, recovery)
                            && hooks
                                .recover(error, &store, claim, &context, deadline, flush.as_ref())
                                .await
                                .map_err(crate::policy::AttemptFailure::scoped)?
                        {
                            return Ok(());
                        }
                        result.map_err(crate::policy::AttemptFailure::scoped)
                    })
                }),
            },
        );
        Ok(())
    }

    /// Registers a scoped handler with default root failure classification.
    /// Wire failures reject; other root failures retry. Post-commit errors never
    /// enter this retry classifier because the parent is already completed.
    pub fn handle<M, H>(&mut self, handler: Arc<H>, flush: Arc<dyn Flush>) -> Result<(), Error>
    where
        M: WireMessage,
        H: ScopedHandler<M>,
    {
        self.handle_with_policy::<M, H, _>(handler, flush, self.timeout, |failure| {
            if matches!(failure, Failure::Wire(_)) {
                FailureDisposition::Reject
            } else {
                FailureDisposition::Retry
            }
        })
    }

    /// Registers a per-message deadline and explicit typed failure classifier.
    /// This is the policy integration boundary; it has no runtime service lookup.
    pub fn handle_with_policy<M, H, F>(
        &mut self,
        handler: Arc<H>,
        flush: Arc<dyn Flush>,
        timeout: Duration,
        classify: F,
    ) -> Result<(), Error>
    where
        M: WireMessage,
        H: ScopedHandler<M>,
        F: Fn(&Failure<H::Error>) -> FailureDisposition + Send + Sync + 'static,
    {
        if self.policies.is_some() {
            return Err(Error::Invalid("use typed policy registration"));
        }
        let key = (M::NAME.to_owned(), M::VERSION);
        raddle::routing::WireMessageType::of::<M>()
            .map_err(|_| Error::Invalid("invalid wire contract"))?;
        if timeout < Duration::from_millis(1)
            || timeout > Duration::from_secs(3600)
            || self.handlers.contains_key(&key)
            || self.handlers.len() >= 1024
        {
            return Err(Error::Invalid(
                "invalid/duplicate durable handler or timeout",
            ));
        }
        let classify = Arc::new(classify);
        self.handlers.insert(
            key,
            Box::new(move |scope, context, on_decoded| {
                let handler = Arc::clone(&handler);
                let flush = Arc::clone(&flush);
                let classify = Arc::clone(&classify);
                Box::pin(async move {
                    let grouped = scope.is_grouped_execution();
                    scoped::run::<M, H>(
                        handler,
                        scope,
                        context,
                        tokio::time::Instant::now() + timeout,
                        flush,
                        on_decoded,
                    )
                    .await
                    .map(|_| ())
                    .map_err(|error| match error {
                        Failure::UncertainDatabase(_) if grouped => LegacyFailure::Uncertain,
                        Failure::Database(error)
                            if grouped && scoped::shared_completion_failure(&error) =>
                        {
                            LegacyFailure::Infrastructure(error)
                        }
                        error => LegacyFailure::Classified(classify(&error)),
                    })
                })
            }),
        );
        self.lease_timeout = self.lease_timeout.max(timeout);
        Ok(())
    }

    /// Executes one endpoint-local batch, joining every independent result.
    /// Infrastructure failures are reported only after healthy siblings finish.
    /// The count is claims observed, not an acknowledgement of successful work.
    pub async fn run_once(&self) -> Result<usize, Error> {
        self.run_batch(Cancellation::new()).await
    }

    async fn run_batch(&self, cancellation: Cancellation) -> Result<usize, Error> {
        let _receiving = self.receiving.lock().await;
        if self.control.is_paused() || cancellation.is_cancelled() {
            return Ok(0);
        }
        let claims = if let Some(grouping) = &self.grouping {
            self.store
                .claim_grouped_while(
                    &self.name,
                    grouping,
                    self.parallelism,
                    self.lease_timeout + Duration::from_secs(5),
                    || !self.control.is_paused() && !cancellation.is_cancelled(),
                )
                .await?
        } else if self.policies.is_some() {
            self.store
                .claim_policy_for(
                    &self.name,
                    self.parallelism,
                    self.lease_timeout + Duration::from_secs(5),
                    Utc::now(),
                )
                .await?
        } else {
            self.store
                .claim_for(
                    DeliveryKind::Local,
                    &self.name,
                    self.parallelism,
                    self.lease_timeout + Duration::from_secs(5),
                    Utc::now(),
                )
                .await?
        };
        let count = claims.len();
        let results = stream::iter(claims)
            .map(|claim| self.process_claim(claim, cancellation.clone()))
            .buffer_unordered(self.parallelism as usize)
            .collect::<Vec<_>>()
            .await;
        for result in results {
            result?;
        }
        Ok(count)
    }

    async fn run_grouped_hosted(
        &self,
        grouping: &Grouping,
        context: &mut ServiceContext,
        interval: Duration,
    ) -> Result<(), Error> {
        self.store.enroll_grouping(&self.name, grouping).await?;
        context.set_ready(true);
        let stop = Cancellation::new();
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut active = FuturesUnordered::new();
        let mut error = None;
        'serving: loop {
            tokio::select! {
                biased;
                () = context.cancelled() => break,
                Some(result) = active.next() => {
                    if let Err(failure) = result {
                        error = Some(failure);
                        break;
                    }
                }
                _ = ticker.tick(), if active.len() < self.parallelism as usize => {
                    if self.control.is_paused() {
                        continue;
                    }
                    let admit = self.store.claim_grouped_while(
                        &self.name,
                        grouping,
                        self.parallelism - active.len() as u32,
                        self.lease_timeout + Duration::from_secs(5),
                        || !self.control.is_paused() && !stop.is_cancelled(),
                    );
                    tokio::pin!(admit);
                    // Claim I/O must not keep an already admitted handler or
                    // its shutdown path from being polled.
                    let claims = loop {
                        tokio::select! {
                            biased;
                            () = context.cancelled() => break 'serving,
                            Some(result) = active.next() => {
                                if let Err(failure) = result {
                                    error = Some(failure);
                                    break 'serving;
                                }
                            }
                            result = &mut admit => break result,
                        }
                    };
                    match claims {
                        Ok(claims) => {
                            for claim in claims {
                                active.push(self.process_claim(claim, stop.clone()));
                            }
                        }
                        Err(failure) => {
                            error = Some(failure);
                            break;
                        }
                    }
                }
            }
        }
        if error.is_none() {
            stop.cancel();
        }
        while !active.is_empty() {
            tokio::select! {
                biased;
                () = context.cancelled(), if !stop.is_cancelled() => stop.cancel(),
                result = active.next() => {
                    if let Some(Err(failure)) = result {
                        error.get_or_insert(failure);
                    }
                }
            }
        }
        error.map_or(Ok(()), Err)
    }

    async fn process_claim(
        &self,
        claim: Claim,
        shutdown: Cancellation,
    ) -> Result<ClaimOutcome, Error> {
        if self.policies.is_some() {
            return self.process_policy_claim(claim, shutdown).await;
        }
        let envelope = match claim.envelope() {
            Ok(envelope) => envelope,
            Err(Error::Wire(_)) => {
                return self
                    .record_failure(&claim, FailureDisposition::Reject, "invalid-envelope")
                    .await;
            }
            Err(error) => return Err(error),
        };
        let Some(handler) = self
            .handlers
            .get(&(envelope.contract().to_owned(), envelope.version()))
        else {
            return self
                .record_failure(&claim, FailureDisposition::Reject, "unregistered-contract")
                .await;
        };
        let origin = match TrustedOrigin::authenticated(claim.tenant(), claim.source(), None) {
            Ok(origin) => origin,
            Err(_) => {
                return self
                    .record_failure(&claim, FailureDisposition::Reject, "invalid-origin")
                    .await;
            }
        };
        let mut context = MessageContext::new(origin, envelope, Utc::now())
            .with_kafka_coordinates(claim.kafka_coordinates().cloned())
            .with_cancellation(shutdown.child());
        if let Some(bus) = &self.bus {
            context = context.with_bus(bus.clone());
        }
        let scope = match self.store.execution(&claim, Utc::now()).await {
            Ok(scope) => scope,
            Err(Error::StaleClaim) => return Ok(ClaimOutcome::OwnershipLost),
            Err(error) => return Err(error),
        };
        let span = self.attempt_span(&mut context);
        let tap = self
            .bus
            .as_ref()
            .and_then(|bus| bus.durable_attempt_tap(&self.name, &context));
        let mut observation = None;
        let result = handler(scope, context, &mut |context| {
            observation = context.bus().and_then(|bus| {
                bus.activity_tracker()
                    .received(&self.name, context, Some(claim.id()))
            });
        })
        .instrument(span)
        .await;
        if let Some((event, tap)) = tap {
            event.record(&tap, result.is_ok());
        }
        let outcome = match result {
            Ok(()) => Ok(ClaimOutcome::Completed),
            Err(LegacyFailure::Uncertain) => Ok(ClaimOutcome::UncertainRetained),
            Err(LegacyFailure::Infrastructure(error)) => Err(error),
            Err(LegacyFailure::Classified(_)) if shutdown.is_cancelled() => {
                Ok(ClaimOutcome::Recoverable)
            }
            Err(LegacyFailure::Classified(disposition)) => {
                self.record_failure(&claim, disposition, "handler-failed")
                    .await
            }
        }?;
        if let Some(observation) = observation {
            match outcome {
                ClaimOutcome::Completed => observation.outcome(ActivityKind::Succeeded),
                ClaimOutcome::Quarantined => observation.outcome(ActivityKind::Failed),
                _ => {}
            }
        }
        Ok(outcome)
    }

    async fn record_failure(
        &self,
        claim: &Claim,
        disposition: FailureDisposition,
        code: &'static str,
    ) -> Result<ClaimOutcome, Error> {
        match self
            .store
            .fail(claim, disposition, self.policy, code, Utc::now())
            .await
        {
            Ok(()) if disposition == FailureDisposition::Reject => Ok(ClaimOutcome::Quarantined),
            // A retry disposition can also exhaust the attempt budget.
            Ok(()) => Ok(ClaimOutcome::FailureRecorded),
            Err(Error::StaleClaim) => Ok(ClaimOutcome::OwnershipLost),
            Err(error) => Err(error),
        }
    }

    /// Attaches the receiving owner. Host stop cancels unfinished pre-commit
    /// phases, joins Finally/disposal, and leaves leases recoverable. Buffered
    /// queues instead drain their accepted memory jobs to completion.
    pub fn attach(self, host: &mut Host, interval: Duration) -> Result<(), HostError> {
        if interval.is_zero() {
            return Err(HostError::Invalid("zero durable poll interval"));
        }
        let name = self.name.clone();
        let endpoint = Arc::new(self);
        host.messaging_service(&name, RestartPolicy::NEVER, move |mut context| {
            let endpoint = Arc::clone(&endpoint);
            async move {
                if let Some(grouping) = &endpoint.grouping {
                    return endpoint
                        .run_grouped_hosted(grouping, &mut context, interval)
                        .await
                        .map_err(|_| ServiceFailure::Transient);
                }
                context.set_ready(true);
                loop {
                    let cancellation = Cancellation::new();
                    let batch = endpoint.run_batch(cancellation.clone());
                    tokio::pin!(batch);
                    tokio::select! {
                        biased;
                        () = context.cancelled() => {
                            cancellation.cancel();
                            batch.await.map_err(|_| ServiceFailure::Transient)?;
                            return Ok(());
                        }
                        result = &mut batch => { result.map_err(|_| ServiceFailure::Transient)?; }
                    }
                    tokio::select! {
                        biased;
                        () = context.cancelled() => return Ok(()),
                        _ = tokio::time::sleep(interval) => {},
                    }
                }
            }
        })
    }
}

#[cfg(test)]
#[path = "durable_tests.rs"]
mod tests;
