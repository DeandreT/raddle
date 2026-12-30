//! Sequential, bounded volatile policy queues owned by the application Host.

use std::collections::BTreeMap;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use futures_util::FutureExt;

use raddle::wire::WireMessage;
use raddle_host::{Host, HostError, RestartPolicy, ServiceFailure};
use raddle_policies::{
    Direction, DriverError, InMemoryEndpoint, MemoryDelivery, MemoryStatus, PolicyError,
    ReplaySafety, ScopedQuotas, UnknownMessageHandler,
};
use raddle_postgres::Store;
use tokio::sync::{Mutex, OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};
use uuid::Uuid;

use crate::policy::AttemptFailure;
use crate::scoped::{self, Flush, ScopedHandler};
use crate::tracking::ActivityKind;
use crate::{BoxFuture, Cancellation, EndpointPolicies, ExceptionHooks, MessageContext};

mod recovery;

type Key = (String, u32);
type Handler =
    Arc<dyn Fn(MessageContext) -> BoxFuture<'static, Result<(), AttemptFailure>> + Send + Sync>;
struct Registered {
    handler: Handler,
    replay: ReplaySafety,
    valid: fn(&raddle::wire::Envelope) -> bool,
}
type Registry = BTreeMap<Key, Registered>;
type IdentityIndex = BTreeMap<Uuid, (crate::TrustedOrigin, Vec<u8>)>;
type SharedIdentities = Arc<StdMutex<IdentityIndex>>;

enum Command {
    Admit(Box<MessageContext>, OwnedSemaphorePermit),
    Retry(Uuid, oneshot::Sender<Result<(), DriverError>>),
    Resume(Uuid, ReplaySafety, oneshot::Sender<Result<(), DriverError>>),
}

/// Frozen sending and inspection handle. Capacity includes retained completed,
/// failed and interrupted identities, not just waiting work. Process exit loses
/// all custody; no broker acknowledgement or durability claim is implied.
#[derive(Clone)]
pub struct PolicyQueue {
    pub(crate) unknown_json: Option<(
        raddle::wire::EnvelopeLimits,
        std::collections::BTreeSet<Key>,
    )>,
    name: String,
    sender: mpsc::Sender<Command>,
    capacity: Arc<Semaphore>,
    state: Arc<StdMutex<Vec<MemoryDelivery>>>,
    circuit_reports: watch::Receiver<Option<Duration>>,
    identities: SharedIdentities,
    quotas: Option<Arc<ScopedQuotas>>,
    pub(crate) diagnostics: Arc<crate::diagnostics::PolicyQueueDescription>,
}
impl PolicyQueue {
    /// Explicit configured name; bus aliases must match it.
    pub fn name(&self) -> &str {
        &self.name
    }

    pub(crate) fn limits(&self, contract: &str) -> bool {
        self.quotas
            .as_ref()
            .is_some_and(|quotas| quotas.select(&self.name, contract).is_some())
    }
    /// Nonblocking bounded memory custody. A full retained-identity budget is an
    /// explicit refusal rather than an indefinitely waiting hidden backlog.
    /// Dispatch through `MessageBus` to observe attempts in that bus's tracking.
    pub async fn submit(&self, context: MessageContext) -> Result<(), DriverError> {
        context
            .envelope()
            .require_legacy_dispatch()
            .map_err(|_| DriverError::Invalid)?;
        context
            .envelope()
            .validate(Default::default())
            .map_err(|_| DriverError::Invalid)?;
        let bytes = context
            .envelope()
            .to_vec()
            .map_err(|_| DriverError::Invalid)?;
        let id = context.envelope().id();
        let mut identities = self.identities.lock().map_err(|_| DriverError::Custody)?;
        if let Some((origin, original)) = identities.get(&id) {
            return if origin == context.origin() && *original == bytes {
                Ok(())
            } else {
                Err(DriverError::Invalid)
            };
        }
        let permit = Arc::clone(&self.capacity)
            .try_acquire_owned()
            .map_err(|_| DriverError::Custody)?;
        let origin = context.origin().clone();
        self.sender
            .try_send(Command::Admit(Box::new(context), permit))
            .map_err(|_| DriverError::Custody)?;
        identities.insert(id, (origin, bytes));
        Ok(())
    }
    /// Retained delivery states with redacted envelope Debug.
    pub fn deliveries(&self) -> Result<Vec<MemoryDelivery>, DriverError> {
        Ok(self.state.lock().map_err(|_| DriverError::Custody)?.clone())
    }
    /// Observes only the receive circuit, independently of ordinary pause and
    /// quota policy. A value is a cooldown deadline on the runner's monotonic
    /// clock. `None` means no trip. A tripped circuit keeps its deadline until
    /// a probe succeeds; the observation source closes when the runner exits.
    pub fn watch_circuit_pause(&self) -> watch::Receiver<Option<Duration>> {
        self.circuit_reports.clone()
    }
    /// Operator retry only for the specified dead letter, never its siblings.
    pub async fn retry_dead_letter(&self, id: Uuid) -> Result<(), DriverError> {
        let (sender, receiver) = oneshot::channel();
        self.sender
            .send(Command::Retry(id, sender))
            .await
            .map_err(|_| DriverError::Custody)?;
        receiver.await.map_err(|_| DriverError::Custody)?
    }
    /// Explicit authorization for interrupted, potentially uncertain effects.
    pub async fn resume_interrupted(
        &self,
        id: Uuid,
        replay: ReplaySafety,
    ) -> Result<(), DriverError> {
        let (sender, receiver) = oneshot::channel();
        self.sender
            .send(Command::Resume(id, replay, sender))
            .await
            .map_err(|_| DriverError::Custody)?;
        receiver.await.map_err(|_| DriverError::Custody)?
    }
}

/// Explicit typed error/handler registration before the queue is frozen.
/// This receiving block is sequential; configure independent named queues for
/// independent parallelism. No future, worker or connection starts at registration.
pub struct PolicyQueueBuilder {
    name: String,
    capacity: usize,
    timeout: Duration,
    policies: EndpointPolicies,
    handlers: Registry,
    unknown: UnknownMessageHandler,
}
impl PolicyQueueBuilder {
    /// Constructs one application-owned queue. Each attempt has its own budget.
    pub fn new(
        name: &str,
        capacity: usize,
        timeout: Duration,
        policies: EndpointPolicies,
    ) -> Result<Self, DriverError> {
        raddle::SubscriptionName::try_new(name).map_err(|_| DriverError::Invalid)?;
        if !(1..=65536).contains(&capacity)
            || !(Duration::from_millis(1)..=Duration::from_secs(3600)).contains(&timeout)
            || policies.shared_rate_limits.is_some()
        {
            return Err(DriverError::Invalid);
        }
        Ok(Self {
            name: name.to_owned(),
            capacity,
            timeout,
            policies,
            handlers: BTreeMap::new(),
            unknown: UnknownMessageHandler::new(Default::default(), Default::default())
                .map_err(|_| DriverError::Invalid)?,
        })
    }
    /// Configures unknown-message observers/disposition independently of retries.
    pub fn unknown_messages(&mut self, unknown: UnknownMessageHandler) {
        self.unknown = unknown;
    }
    fn register<M: WireMessage>(
        &mut self,
        handler: Handler,
        replay: ReplaySafety,
    ) -> Result<(), DriverError> {
        raddle::routing::WireMessageType::of::<M>().map_err(|_| DriverError::Invalid)?;
        let key = (M::NAME.to_owned(), M::VERSION);
        if self.handlers.len() >= 1024
            || self.handlers.contains_key(&key)
            || replay == ReplaySafety::AtLeastOnceSend
        {
            return Err(DriverError::Invalid);
        }
        self.handlers.insert(
            key,
            Registered {
                handler,
                replay,
                valid: |envelope| envelope.decode::<M>().is_ok(),
            },
        );
        Ok(())
    }
    /// Registers the exact application error type; message, endpoint and global
    /// filters inspect it directly, never a Display string or erased queue error.
    pub fn handle<M, E, F, Fut>(
        &mut self,
        handler: F,
        replay: ReplaySafety,
    ) -> Result<(), DriverError>
    where
        M: WireMessage,
        E: std::error::Error + Send + Sync + 'static,
        F: Fn(M, MessageContext) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<(), E>> + Send + 'static,
    {
        let handler = Arc::new(handler);
        let timeout = self.timeout;
        self.register::<M>(Arc::new(move |context| {
            let handler = Arc::clone(&handler);
            Box::pin(async move {
                let message = context.envelope().decode::<M>().map_err(|_| AttemptFailure::InvalidInput)?;
                tokio::select! {
                    biased;
                    () = context.cancellation().cancelled() => Err(AttemptFailure::Cancelled),
                    _ = tokio::time::sleep(timeout) => { context.cancellation().cancel(); Err(AttemptFailure::Application(Box::new(PolicyTimeout))) },
                    result = AssertUnwindSafe(async { handler(message, context.clone()).await }).catch_unwind() => match result {
                        Ok(result) => result.map_err(|error| AttemptFailure::Application(Box::new(error))),
                        Err(_) => Err(AttemptFailure::Application(Box::new(scoped::Failure::<E>::Panicked))),
                    },
                }
            })
        }), replay)
    }
    /// Runs the original scoped pipeline with fresh resources/SQL per attempt.
    /// Uncertain commit/rollback retains only that delivery for explicit
    /// reconciliation; shared scope-admission errors still fail the service.
    /// Post-commit errors never replay the parent.
    pub fn scoped<M, H>(
        &mut self,
        handler: Arc<H>,
        store: Store,
        flush: Arc<dyn Flush>,
        replay: ReplaySafety,
    ) -> Result<(), DriverError>
    where
        M: WireMessage,
        H: ScopedHandler<M>,
    {
        self.register_scoped::<M, H>(handler, store, flush, replay, None)
    }

    /// Runs ordered application-error hooks after rollback and scoped cleanup.
    /// A match commits all returned children together before completing the
    /// volatile parent. The parent itself has no durable crash recovery.
    /// Unmatched errors and known local recovery failures retain the original
    /// typed retry policy. Uncertain commits require reconciliation.
    pub fn scoped_with_exception_hooks<M, H>(
        &mut self,
        handler: Arc<H>,
        store: Store,
        flush: Arc<dyn Flush>,
        replay: ReplaySafety,
        hooks: ExceptionHooks<H::Error>,
    ) -> Result<(), DriverError>
    where
        M: WireMessage,
        H: ScopedHandler<M>,
    {
        self.register_scoped::<M, H>(handler, store, flush, replay, Some(Arc::new(hooks)))
    }

    fn register_scoped<M, H>(
        &mut self,
        handler: Arc<H>,
        store: Store,
        flush: Arc<dyn Flush>,
        replay: ReplaySafety,
        hooks: Option<Arc<ExceptionHooks<H::Error>>>,
    ) -> Result<(), DriverError>
    where
        M: WireMessage,
        H: ScopedHandler<M>,
    {
        let timeout = self.timeout;
        self.register::<M>(
            Arc::new(move |context| {
                let handler = Arc::clone(&handler);
                let store = store.clone();
                let flush = Arc::clone(&flush);
                let recovery = hooks
                    .as_ref()
                    .map(|hooks| (hooks.clone(), context.clone(), flush.clone()));
                Box::pin(async move {
                    let deadline = tokio::time::Instant::now() + timeout;
                    let scope = store
                        .begin()
                        .await
                        .map_err(AttemptFailure::Infrastructure)?;
                    let result = scoped::run_strict::<M, H>(
                        handler,
                        scope,
                        context,
                        deadline,
                        flush,
                        |_| (),
                    )
                    .await
                    .map(|_| ());
                    if let (Err(scoped::Failure::Handler(error)), Some((hooks, context, flush))) =
                        (&result, recovery)
                        && recovery::handle(
                            &hooks,
                            error,
                            &store,
                            &context,
                            deadline,
                            flush.as_ref(),
                        )
                        .await?
                    {
                        return Ok(());
                    }
                    result.map_err(AttemptFailure::scoped)
                })
            }),
            replay,
        )
    }
    /// Freezes configuration and returns the bus handle plus its sole Host owner.
    pub fn build(mut self) -> Result<(PolicyQueue, PolicyQueueRunner), DriverError> {
        let mut endpoint =
            InMemoryEndpoint::new(self.name.clone(), Direction::Handling, self.capacity)?
                .with_recovery_timeout(self.timeout)?;
        if let Some(circuit) = self.policies.admission.get_mut().circuit.take() {
            endpoint = endpoint.with_circuit(circuit)?;
        }
        if let Some(quotas) = &self.policies.quotas {
            endpoint = endpoint.with_quotas(Arc::clone(quotas));
        }
        let (sender, receiver) = mpsc::channel(self.capacity);
        let (circuit_status, circuit_reports) = watch::channel(None);
        let state = Arc::new(StdMutex::new(Vec::new()));
        let identities = Arc::new(StdMutex::new(BTreeMap::new()));
        let diagnostics = Arc::new(crate::diagnostics::PolicyQueueDescription::new(
            self.capacity,
            self.timeout,
            &self.name,
            self.handlers.keys(),
            self.policies.executor.policies(),
        ));
        let queue = PolicyQueue {
            unknown_json: self
                .unknown
                .tracking_limits()
                .map(|limits| (limits, self.handlers.keys().cloned().collect())),
            name: self.name.clone(),
            sender,
            capacity: Arc::new(Semaphore::new(self.capacity)),
            state: Arc::clone(&state),
            circuit_reports,
            identities: Arc::clone(&identities),
            quotas: self.policies.quotas,
            diagnostics,
        };
        let runner = PolicyQueueRunner {
            name: self.name,
            queue: endpoint,
            executor: self.policies.executor,
            handlers: self.handlers,
            receiver,
            contexts: BTreeMap::new(),
            state,
            circuit_status,
            unknown: self.unknown,
            identities,
        };
        Ok((queue, runner))
    }
}

/// Typed local policy timeout, distinct from shutdown cancellation.
#[derive(Debug, thiserror::Error)]
#[error("local policy attempt timed out")]
pub struct PolicyTimeout;

/// Sole owned receiving block; cannot be started twice or silently rebuilt empty.
pub struct PolicyQueueRunner {
    name: String,
    queue: InMemoryEndpoint,
    executor: raddle_policies::PolicyExecutor,
    handlers: Registry,
    receiver: mpsc::Receiver<Command>,
    contexts: BTreeMap<Uuid, (MessageContext, OwnedSemaphorePermit)>,
    state: Arc<StdMutex<Vec<MemoryDelivery>>>,
    circuit_status: watch::Sender<Option<Duration>>,
    unknown: UnknownMessageHandler,
    identities: SharedIdentities,
}
impl PolicyQueueRunner {
    /// Attaches actual queued execution. Stop cancels pre-commit phases and joins
    /// Finally/disposal; unfinished states remain in the final snapshot rather
    /// than being acknowledged. Forced Host grace expiry cannot promise cleanup.
    pub fn attach(self, host: &mut Host, name: &str) -> Result<(), HostError> {
        let runner = Arc::new(Mutex::new(Some(self)));
        host.messaging_service(name, RestartPolicy::NEVER, move |mut context| {
            let runner = Arc::clone(&runner);
            async move {
                let mut runner = runner.lock().await.take().ok_or(ServiceFailure::Permanent)?;
                let shutdown = Cancellation::new();
                let (sender, mut stop) = watch::channel(false);
                let clock = tokio::time::Instant::now();
                context.set_ready(true);
                loop {
                    while let Ok(command) = runner.receiver.try_recv() { runner.command(command, clock.elapsed()).map_err(|_| ServiceFailure::Transient)?; }
                    let result = {
                        let run = runner.once(clock.elapsed(), &mut stop, &shutdown);
                        tokio::pin!(run);
                        tokio::select! {
                        biased;
                        () = context.cancelled() => { shutdown.cancel(); sender.send_replace(true); run.await }
                        result = &mut run => result,
                        }
                    };
                    result.map_err(|_| ServiceFailure::Transient)?;
                    if shutdown.is_cancelled() { break; }
                    tokio::select! {
                        biased;
                        () = context.cancelled() => { shutdown.cancel(); sender.send_replace(true); break; }
                        command = runner.receiver.recv() => match command { Some(command) => runner.command(command, clock.elapsed()).map_err(|_| ServiceFailure::Transient)?, None => break },
                        _ = tokio::time::sleep(Duration::from_millis(1)) => {},
                    }
                }
                runner.receiver.close();
                while let Some(command) = runner.receiver.recv().await { runner.command(command, clock.elapsed()).map_err(|_| ServiceFailure::Transient)?; }
                runner.snapshot().map_err(|_| ServiceFailure::Transient)?;
                Ok(())
            }
        })
    }
    fn command(&mut self, command: Command, now: Duration) -> Result<(), DriverError> {
        match command {
            Command::Admit(context, permit) => {
                let id = context.envelope().id();
                let replay = self
                    .handlers
                    .get(&(
                        context.envelope().contract().to_owned(),
                        context.envelope().version(),
                    ))
                    .map(|registered| registered.replay)
                    .unwrap_or_default();
                let mut delivery = MemoryDelivery::new(context.envelope().clone());
                delivery.replay = replay;
                // Duplicate admission never destroys an already accepted sibling.
                if self.contexts.contains_key(&id) {
                    return Ok(());
                }
                self.queue.enqueue(delivery)?;
                self.contexts.insert(id, (*context, permit));
            }
            Command::Retry(id, response) => {
                let _ = response.send(self.queue.retry_dead_letter(id, now));
            }
            Command::Resume(id, replay, response) => {
                let _ = response.send(self.queue.resume_interrupted(id, now, replay));
            }
        }
        self.snapshot()
    }
    fn snapshot(&self) -> Result<(), DriverError> {
        *self.state.lock().map_err(|_| DriverError::Custody)? = self.queue.deliveries().to_vec();
        let pause = self.queue.circuit_pause_until();
        self.circuit_status
            .send_if_modified(|last| std::mem::replace(last, pause) != pause);
        Ok(())
    }
    async fn once(
        &mut self,
        now: Duration,
        stop: &mut watch::Receiver<bool>,
        shutdown: &Cancellation,
    ) -> Result<(), DriverError> {
        let next = self.queue.next_ready(now);
        let active_id = next.map(|delivery| delivery.envelope.id());
        if next.is_some_and(|delivery| {
            self.handlers
                .get(&(
                    delivery.envelope.contract().to_owned(),
                    delivery.envelope.version(),
                ))
                .is_some_and(|registered| !(registered.valid)(&delivery.envelope))
        }) {
            self.queue.reject_next(now).await?;
            return self.snapshot();
        }
        if let Some(delivery) = next
            && !self.handlers.contains_key(&(
                delivery.envelope.contract().to_owned(),
                delivery.envelope.version(),
            ))
        {
            let (context, _) = self
                .contexts
                .get_mut(&delivery.envelope.id())
                .ok_or(DriverError::Custody)?;
            self.queue
                .handle_next_unknown(
                    &mut self.unknown,
                    context.unknown_json.as_ref().map(|raw| raw.0.as_ref()),
                    now,
                )
                .await?;
            context.unknown_json = None;
            return self.snapshot();
        }
        let handlers = &self.handlers;
        let contexts = &self.contexts;
        let name = &self.name;
        let mut observation = None;
        // run_joined already retains outer errors without a policy/circuit
        // sample. Distinguish this one typed outcome from shared infrastructure
        // failure without changing the lower-level driver's error contract.
        let uncertain = AtomicBool::new(false);
        let observed_uncertain = &uncertain;
        let mut result = self
            .queue
            .run_joined(&self.executor, now, stop, |envelope| {
                let message_id = envelope.id();
                let context = contexts.get(&message_id).map(|(context, _)| {
                    context.clone().with_cancellation(shutdown.child())
                });
                let handler = handlers.get(&(envelope.contract().to_owned(), envelope.version()));
                // The typed body was checked before the driver admitted this attempt.
                observation = context.as_ref().and_then(|context| {
                    context
                        .bus()
                        .and_then(|bus| bus.activity_tracker().received(name, context, None))
                });
                async move {
                    let context = context.ok_or(DriverError::Custody)?;
                    let registered = handler.ok_or(DriverError::Invalid)?;
                    let outcome = AssertUnwindSafe(async { (registered.handler)(context).await })
                        .catch_unwind()
                        .await
                        .map_err(|_| DriverError::Custody)?;
                    match outcome {
                        Ok(()) => Ok(Ok(())),
                        Err(AttemptFailure::Application(error)) => Ok(Err(error)),
                        Err(AttemptFailure::Uncertain(error)) => {
                            tracing::error!(%message_id, error = %error,
                                "policy transaction uncertain; retaining memory custody pending explicit reconciliation");
                            observed_uncertain.store(true, Ordering::Relaxed);
                            Err(DriverError::Custody)
                        }
                        // A failed fresh scope admission or other shared error is
                        // still reported by the Host, never blanket-suppressed.
                        Err(AttemptFailure::Infrastructure(_)) => Err(DriverError::Custody),
                        Err(AttemptFailure::InvalidInput) => Err(DriverError::Invalid),
                        Err(AttemptFailure::Cancelled) => {
                            Ok(Err(Box::new(Cancelled) as PolicyError))
                        }
                    }
                }
            })
            .await;
        if uncertain.load(Ordering::Relaxed)
            && matches!(result, Err(DriverError::Custody))
            && active_id.is_some_and(|id| {
                self.queue.deliveries().iter().any(|delivery| {
                    delivery.envelope.id() == id && delivery.status == MemoryStatus::Interrupted
                })
            })
        {
            // Only suppress the typed uncertain outcome AFTER the driver has
            // actually retained it. Any failed retention/state error propagates.
            result = Ok(true);
        }
        if result.is_err() {
            let _ = self.queue.recover_interrupted();
        }
        // Capture this attempt's settlement before operator commands can
        // change it; publish the outcome only after updating the snapshot.
        let activity = observation
            .filter(|_| result.is_ok())
            .and_then(|observation| {
                let id = active_id?;
                let delivery = self
                    .queue
                    .deliveries()
                    .iter()
                    .find(|delivery| delivery.envelope.id() == id)?;
                let kind = match delivery.status {
                    MemoryStatus::Ready => ActivityKind::RetryScheduled,
                    MemoryStatus::Completed => ActivityKind::Succeeded,
                    MemoryStatus::Discarded | MemoryStatus::DeadLetter { .. } => {
                        ActivityKind::Failed
                    }
                    MemoryStatus::Interrupted | MemoryStatus::Active => return None,
                };
                Some((observation, kind))
            });
        // Admission acknowledgements can arrive through the bounded channel
        // while this owner executes a handler. Merge that accepted frontier
        // before giving a recovered item its actual application queue-tail slot.
        let identities = Arc::clone(&self.identities);
        let _admission = identities.lock().map_err(|_| DriverError::Custody)?;
        let pending = self.receiver.len();
        for _ in 0..pending {
            if let Ok(command) = self.receiver.try_recv() {
                self.command(command, now)?;
            }
        }
        if let Some(id) = active_id
            && self.queue.deliveries().iter().any(|delivery| {
                delivery.envelope.id() == id && delivery.status == MemoryStatus::Ready
            })
        {
            self.queue.move_ready_to_tail(id)?;
        }
        self.snapshot()?;
        if let Some((observation, kind)) = activity {
            observation.outcome(kind);
        }
        result.map(|_| ())
    }
}

#[derive(Debug, thiserror::Error)]
#[error("managed policy execution cancelled")]
struct Cancelled;
