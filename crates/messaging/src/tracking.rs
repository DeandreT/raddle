//! In-process message activity for explicitly tracked buses and receiving endpoints.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};
use std::time::Duration;

use raddle::wire::WireMessage;
use tokio::sync::Notify;
use tokio::time::{Instant, timeout_at};
use uuid::Uuid;

use crate::{BusError, MessageBus, MessageContext, QueueError};

const HISTORY_CAPACITY: usize = 1024;

pub(crate) type ActivityFilter = Arc<dyn Fn(&str, &MessageContext) -> bool + Send + Sync>;

/// Observation filters for a tracking session. Models wire contracts and
/// local endpoint aliases rather than runtime assemblies. A filter affects
/// dispatch, handler activity and missing handlers. Direct publisher
/// acknowledgements are always visible to the tracking session.
#[derive(Default)]
#[must_use]
pub struct TrackingOptions {
    ignores: Vec<ActivityFilter>,
    include_bus_ignored: bool,
}

impl TrackingOptions {
    /// Ignore an observation when the predicate matches its endpoint or
    /// context. Use a synchronous, side-effect-free predicate. A panic in a
    /// predicate is treated as no match, without changing the handler result.
    pub fn ignore(
        mut self,
        predicate: impl Fn(&str, &MessageContext) -> bool + Send + Sync + 'static,
    ) -> Self {
        self.ignores.push(Arc::new(predicate));
        self
    }

    /// Ignore the named type's exact wire contract and version.
    pub fn ignore_message<M: WireMessage>(self) -> Self {
        self.ignore(|_, context| {
            context.envelope().contract() == M::NAME && context.envelope().version() == M::VERSION
        })
    }

    /// Bypass configured bus defaults for every enrolled bus. Session filters
    /// still apply.
    pub fn include_bus_ignored(mut self) -> Self {
        self.include_bus_ignored = true;
        self
    }
}

/// A recorded point in message dispatch or handler execution.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ActivityKind {
    /// A local delivery entered dispatch, before queue admission.
    Dispatched,
    /// The decoded message reached the registered handler pipeline.
    Received,
    /// The buffered handler finished successfully or the durable scope committed.
    Succeeded,
    /// The buffered handler failed or a durable terminal failure was persisted.
    Failed,
    /// The handler pipeline returned an explicit cancellation.
    Cancelled,
    /// An endpoint policy placed a retry back in its queue. The delivery can be
    /// due immediately or at a future time; memory queues do not persist it.
    RetryScheduled,
    /// The selected local route had no handler for the resulting contract and
    /// version. This does not satisfy a typed wait for handler completion.
    NoHandler,
    /// The direct remote publisher confirmed the endpoint's transport custody.
    /// This is not a business reply, downstream handler result or outbox settlement.
    Acknowledged,
    /// The configured direct publication test endpoint discarded the message.
    /// No provider received it and no remote handler ran.
    Discarded,
    /// A delivery ended without a decoded handler outcome, such as when queue
    /// admission failed, the job was dropped, or its message could not be decoded.
    Abandoned,
}

/// Why an action-scoped wait did not complete successfully.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ExecuteError<E, Condition = WaitError> {
    /// The initiating action returned an error.
    #[error("tracked action failed: {0}")]
    Action(E),
    /// The initiating action did not return before its timeout.
    #[error("timed out running the tracked action")]
    ActionTimedOut,
    /// Tracked local deliveries were still pending at the wait deadline.
    #[error("timed out waiting for tracked local deliveries")]
    ActivityTimedOut,
    /// One or more tracked deliveries failed, were cancelled, or were dropped.
    #[error("one or more tracked local deliveries did not succeed")]
    DeliveryFailed,
    /// History reached its limit before all activity could be observed.
    #[error("tracked message history is full")]
    HistoryFull,
    /// Another action-scoped wait is active on this session.
    #[error("a tracked action is already active")]
    AlreadyExecuting,
    /// The action and condition require a positive, representable duration.
    #[error("invalid tracked action timeout")]
    InvalidTimeout,
    /// The application's explicit completion condition failed.
    #[error("tracked completion condition failed: {0}")]
    Condition(Condition),
}

/// Payload-free activity observed at a bus.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct Activity {
    /// Point in local execution.
    pub kind: ActivityKind,
    /// Configured endpoint alias.
    pub endpoint: String,
    /// Envelope identity.
    pub message_id: Uuid,
    /// PostgreSQL delivery identity for a durable observation. A fanout
    /// shares a message ID but has independent delivery IDs.
    pub delivery_id: Option<Uuid>,
    /// The stable wire contract.
    pub contract: String,
    /// The exact wire version.
    pub version: u32,
    /// Envelope correlation, if present.
    pub correlation_id: Option<Uuid>,
    /// Envelope causation, if present.
    pub causation_id: Option<Uuid>,
    bus_id: Uuid,
}

impl Activity {
    /// Whether this activity was observed at `bus`. Clones identify the same bus.
    #[must_use]
    pub fn was_observed_at(&self, bus: &MessageBus) -> bool {
        self.bus_id == bus.activity_tracker().id
    }
}

/// A snapshot of recorded history.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct ActivityHistory {
    /// Records in the order observed by this session.
    pub records: Vec<Activity>,
    /// Some later records were dropped after reaching the history capacity.
    pub truncated: bool,
}

/// Why a typed wait did not observe a terminal result.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum WaitError {
    /// No matching outcome was recorded within the wait budget.
    #[error("timed out waiting for {contract} v{version} to finish handling")]
    TimedOut {
        /// Expected contract.
        contract: &'static str,
        /// Expected version.
        version: u32,
    },
    /// No correlated observation of the required stage arrived.
    #[error(
        "timed out waiting for {kind:?} of {contract} v{version} in conversation {correlation_id}"
    )]
    ActivityTimedOut {
        /// Required observation stage.
        kind: ActivityKind,
        /// Expected contract.
        contract: &'static str,
        /// Expected version.
        version: u32,
        /// Expected explicit correlation identity.
        correlation_id: Uuid,
    },
    /// The history filled before any matching outcome was recorded.
    #[error("tracked message history is full")]
    HistoryFull,
    /// The selected bus was not enrolled in this session.
    #[error("bus is not enrolled in this tracking session")]
    BusNotTracked,
}

/// One bounded history of handler activity and direct acknowledgements across
/// enrolled buses.
///
/// The session records activity that starts after the bus is enrolled
/// and retains up to 1024 records in total. Other origins and conversations on
/// the selected bus can satisfy a typed wait. The session neither drives nor
/// drains queues; a matching outcome does not imply idleness.
pub struct TrackedSession {
    state: Arc<SessionState>,
    primary: Arc<ActivityTracker>,
    others: Vec<Arc<ActivityTracker>>,
}

impl TrackedSession {
    /// Enrolls another bus in this session without changing routing. Enrolling
    /// the same bus again is harmless. A bus already in a different session
    /// returns an error. Dropping this session releases every enrolled bus.
    pub fn also_track(&mut self, bus: &MessageBus) -> Result<(), BusError> {
        let tracker = bus.activity_tracker();
        if !self.tracks(tracker) {
            tracker.attach(&self.state)?;
            self.others.push(Arc::clone(tracker));
        }
        Ok(())
    }

    /// Returns the observed history so far, including after a wait times out.
    pub fn history(&self) -> ActivityHistory {
        lock(&self.state.progress).history.clone()
    }

    /// Runs an action, then waits for the ordinary local deliveries observed
    /// during this operation to finish. The action and the delivery wait each
    /// have the same separate timeout. The action's error is returned directly;
    /// delivery failures are reported once the tracked deliveries finish.
    /// An overlapping operation or truncated history returns an error. Inspect
    /// [`Self::history`] for the activity recorded before an error.
    ///
    /// Work begins counting at primary-bus dispatch to [`crate::BusBuilder::handle`],
    /// including work awaiting queue admission or handler entry. Work dispatched
    /// before this call is not counted. Bus clones share the observation window,
    /// subject to the session and bus activity filters. Scoped, scheduled,
    /// durable, remote and request/reply work is outside this wait.
    ///
    /// Returning or dropping this future stops counting deliveries for this
    /// operation. An action timeout drops the action future and any inline work
    /// it owns. Neither timeout cancels already admitted buffered work or stops
    /// the session's typed tracking.
    /// The operation neither drives queues nor guarantees the bus will stay idle.
    pub async fn execute_and_wait<T, E>(
        &self,
        timeout: Duration,
        action: impl std::future::Future<Output = Result<T, E>>,
    ) -> Result<T, ExecuteError<E>> {
        let execution = self.state.begin_execution(true)?;
        let value = tokio::time::timeout(timeout, action)
            .await
            .map_err(|_| ExecuteError::ActionTimedOut)?
            .map_err(ExecuteError::Action)?;
        tokio::time::timeout(timeout, execution.wait_for_deliveries())
            .await
            .map_err(|_| ExecuteError::ActivityTimedOut)??;
        Ok(value)
    }

    /// Runs an action and an explicit completion condition under one deadline.
    ///
    /// The condition observes records starting just before the action was polled,
    /// including records from the action itself. Only explicitly selected work
    /// participates. It can also read committed state from application stores
    /// using [`Completion::remaining`] to bound that part of the wait.
    pub async fn execute_with_condition<T, E, C, F>(
        &self,
        timeout: Duration,
        action: impl std::future::Future<Output = Result<T, E>>,
        condition: impl for<'a> AsyncFnOnce(Completion<'a>) -> Result<C, F>,
    ) -> Result<(T, C), ExecuteError<E, F>> {
        let deadline = Instant::now()
            .checked_add(timeout)
            .filter(|_| !timeout.is_zero())
            .ok_or(ExecuteError::InvalidTimeout)?;
        let execution = self.state.begin_execution(false)?;
        let value = timeout_at(deadline, action)
            .await
            .map_err(|_| ExecuteError::ActionTimedOut)?
            .map_err(ExecuteError::Action)?;
        if Instant::now() >= deadline {
            return Err(ExecuteError::ActivityTimedOut);
        }
        let observations = Completion {
            session: self,
            history_start: execution.history_start,
            deadline,
        };
        let result = timeout_at(deadline, async { condition(observations).await })
            .await
            .map_err(|_| ExecuteError::ActivityTimedOut)?
            .map_err(ExecuteError::Condition)?;
        Ok((value, result))
    }

    /// Waits for the first success or failure with `M`'s exact contract and
    /// version at the bus that started this session, including outcomes already
    /// recorded in this session. Receipt, explicit cancellation, scheduled
    /// retries and a missing handler do not satisfy the wait. Timeout does not
    /// stop the session or cancel application work.
    pub async fn wait_for_message<M: WireMessage>(
        &self,
        timeout: Duration,
    ) -> Result<Activity, WaitError> {
        self.wait_at::<M>(self.primary.id, timeout).await
    }

    /// Like [`Self::wait_for_message`], but selects a specific enrolled bus.
    /// Selecting a bus does not enroll it.
    pub async fn wait_for_message_at<M: WireMessage>(
        &self,
        bus: &MessageBus,
        timeout: Duration,
    ) -> Result<Activity, WaitError> {
        let tracker = bus.activity_tracker();
        if !self.tracks(tracker) {
            return Err(WaitError::BusNotTracked);
        }
        self.wait_at::<M>(tracker.id, timeout).await
    }

    fn tracks(&self, tracker: &ActivityTracker) -> bool {
        self.primary.id == tracker.id || self.others.iter().any(|other| other.id == tracker.id)
    }

    async fn wait_at<M: WireMessage>(
        &self,
        bus_id: Uuid,
        timeout: Duration,
    ) -> Result<Activity, WaitError> {
        tokio::time::timeout(
            timeout,
            self.wait::<M>(bus_id, 0, |record| {
                matches!(record.kind, ActivityKind::Succeeded | ActivityKind::Failed)
            }),
        )
        .await
        .map_err(|_| WaitError::TimedOut {
            contract: M::NAME,
            version: M::VERSION,
        })?
    }

    async fn wait<M: WireMessage>(
        &self,
        bus_id: Uuid,
        mut inspected: usize,
        matches: impl Fn(&Activity) -> bool,
    ) -> Result<Activity, WaitError> {
        loop {
            // Notify's broadcast generation is captured before inspecting history.
            let changed = self.state.changed.notified();
            {
                let progress = lock(&self.state.progress);
                let history = &progress.history;
                if let Some(record) = history.records[inspected..].iter().find(|record| {
                    record.bus_id == bus_id
                        && record.contract == M::NAME
                        && record.version == M::VERSION
                        && matches(record)
                }) {
                    return Ok(record.clone());
                }
                if history.truncated {
                    return Err(WaitError::HistoryFull);
                }
                inspected = history.records.len();
            }
            changed.await;
        }
    }
}

/// Observations in the current explicit completion window.
pub struct Completion<'a> {
    session: &'a TrackedSession,
    history_start: usize,
    deadline: Instant,
}

impl Completion<'_> {
    /// Time left for additional committed-state or projection checks.
    pub fn remaining(&self) -> Duration {
        self.deadline.saturating_duration_since(Instant::now())
    }

    /// Waits for an exact stage and explicit correlation on an enrolled bus.
    /// An unrelated message of the same type cannot match.
    pub async fn wait_for_at<M: WireMessage>(
        &self,
        bus: &MessageBus,
        correlation_id: Uuid,
        kind: ActivityKind,
    ) -> Result<Activity, WaitError> {
        let tracker = bus.activity_tracker();
        if !self.session.tracks(tracker) {
            return Err(WaitError::BusNotTracked);
        }
        let wait = self
            .session
            .wait::<M>(tracker.id, self.history_start, |record| {
                record.kind == kind && record.correlation_id == Some(correlation_id)
            });
        timeout_at(self.deadline, wait)
            .await
            .map_err(|_| WaitError::ActivityTimedOut {
                kind,
                contract: M::NAME,
                version: M::VERSION,
                correlation_id,
            })?
    }
}

impl Drop for TrackedSession {
    fn drop(&mut self) {
        for tracker in std::iter::once(&self.primary).chain(&self.others) {
            *lock(tracker.active()) = None;
        }
    }
}

pub(crate) struct ActivityTracker {
    id: Uuid,
    active: OnceLock<Mutex<Option<Arc<SessionState>>>>,
    ignores: Vec<ActivityFilter>,
}

impl ActivityTracker {
    pub(crate) fn new(ignores: Vec<ActivityFilter>) -> Self {
        Self {
            id: Uuid::new_v4(),
            active: OnceLock::new(),
            ignores,
        }
    }

    fn active(&self) -> &Mutex<Option<Arc<SessionState>>> {
        self.active.get_or_init(Mutex::default)
    }

    fn attach(&self, state: &Arc<SessionState>) -> Result<(), BusError> {
        let mut active = lock(self.active());
        if active.is_some() {
            return Err(BusError::Invalid("message tracking session already active"));
        }
        *active = Some(Arc::clone(state));
        Ok(())
    }

    pub(crate) fn start(
        self: &Arc<Self>,
        options: TrackingOptions,
    ) -> Result<TrackedSession, BusError> {
        let state = Arc::new(SessionState {
            primary: self.id,
            progress: Mutex::default(),
            changed: Notify::new(),
            options,
        });
        self.attach(&state)?;
        Ok(TrackedSession {
            state,
            primary: Arc::clone(self),
            others: Vec::new(),
        })
    }

    pub(crate) fn received(
        &self,
        endpoint: &str,
        context: &MessageContext,
        delivery_id: Option<Uuid>,
    ) -> Option<ObservedHandler> {
        let (session, activity) =
            self.observation(endpoint, context, delivery_id, ActivityKind::Received)?;
        session.record(activity.clone());
        Some(ObservedHandler {
            session: Arc::downgrade(&session),
            activity,
        })
    }

    pub(crate) fn publication(
        &self,
        endpoint: &str,
        context: &MessageContext,
        kind: ActivityKind,
    ) -> Option<ObservedHandler> {
        let (session, activity) = self.observation(endpoint, context, None, kind)?;
        Some(ObservedHandler {
            session: Arc::downgrade(&session),
            activity,
        })
    }

    pub(crate) fn dispatched(
        &self,
        endpoint: &str,
        context: &MessageContext,
    ) -> Option<PendingDelivery> {
        let (session, activity) =
            self.observation(endpoint, context, None, ActivityKind::Dispatched)?;
        if session.primary != self.id {
            return None;
        }
        let mut progress = lock(&session.progress);
        let execution = progress.execution.as_mut().filter(|e| e.track_deliveries)?;
        execution.pending += 1;
        let generation = execution.generation;
        progress.history.record(activity.clone());
        drop(progress);
        session.changed.notify_waiters();
        Some(PendingDelivery {
            session: Arc::downgrade(&session),
            generation,
            activity,
            succeeded: None,
        })
    }

    pub(crate) fn no_handler(&self, endpoint: &str, context: &MessageContext) {
        if let Some((session, activity)) =
            self.observation(endpoint, context, None, ActivityKind::NoHandler)
        {
            session.record(activity);
        }
    }

    fn observation(
        &self,
        endpoint: &str,
        context: &MessageContext,
        delivery_id: Option<Uuid>,
        kind: ActivityKind,
    ) -> Option<(Arc<SessionState>, Activity)> {
        let session = Arc::clone(lock(self.active.get()?).as_ref()?);
        let options = &session.options;
        let matches = |filter: &ActivityFilter| {
            catch_unwind(AssertUnwindSafe(|| filter(endpoint, context))).unwrap_or(false)
        };
        if kind != ActivityKind::Acknowledged
            && (options.ignores.iter().any(matches)
                || (!options.include_bus_ignored && self.ignores.iter().any(matches)))
        {
            return None;
        }
        let envelope = context.envelope();
        let activity = Activity {
            kind,
            endpoint: endpoint.to_owned(),
            message_id: envelope.id(),
            delivery_id,
            contract: envelope.contract().into(),
            version: envelope.version(),
            correlation_id: envelope.correlation_id(),
            causation_id: envelope.causation_id(),
            bus_id: self.id,
        };
        Some((session, activity))
    }
}

pub(crate) struct PendingDelivery {
    session: Weak<SessionState>,
    generation: u64,
    activity: Activity,
    succeeded: Option<bool>,
}

impl PendingDelivery {
    pub(crate) fn finished(mut self, result: Result<(), QueueError>) {
        self.succeeded = Some(result.is_ok());
    }
}

impl Drop for PendingDelivery {
    fn drop(&mut self) {
        let Some(session) = self.session.upgrade() else {
            return;
        };
        let mut progress = lock(&session.progress);
        if self.succeeded.is_none() {
            self.activity.kind = ActivityKind::Abandoned;
            progress.history.record(self.activity.clone());
        }
        if let Some(execution) = progress.execution.as_mut()
            && execution.generation == self.generation
        {
            execution.pending -= 1;
            execution.failed |= self.succeeded != Some(true);
        }
        drop(progress);
        session.changed.notify_waiters();
    }
}

pub(crate) struct ObservedHandler {
    session: Weak<SessionState>,
    activity: Activity,
}

impl ObservedHandler {
    pub(crate) fn finished(self, result: Result<(), QueueError>) {
        self.outcome(match result {
            Ok(()) => ActivityKind::Succeeded,
            Err(QueueError::Cancelled) => ActivityKind::Cancelled,
            Err(_) => ActivityKind::Failed,
        });
    }

    pub(crate) fn outcome(mut self, kind: ActivityKind) {
        if let Some(session) = self.session.upgrade() {
            self.activity.kind = kind;
            session.record(self.activity);
        }
    }
}

struct SessionState {
    primary: Uuid,
    progress: Mutex<Progress>,
    changed: Notify,
    options: TrackingOptions,
}

#[derive(Default)]
struct Progress {
    history: ActivityHistory,
    execution: Option<Execution>,
    generation: u64,
}

struct Execution {
    generation: u64,
    track_deliveries: bool,
    pending: usize,
    failed: bool,
}

struct ExecutionGuard<'a> {
    state: &'a SessionState,
    generation: u64,
    history_start: usize,
}

impl Drop for ExecutionGuard<'_> {
    fn drop(&mut self) {
        let mut progress = lock(&self.state.progress);
        if progress
            .execution
            .as_ref()
            .is_some_and(|e| e.generation == self.generation)
        {
            progress.execution = None;
        }
    }
}

impl ExecutionGuard<'_> {
    async fn wait_for_deliveries<E>(&self) -> Result<(), ExecuteError<E>> {
        loop {
            let changed = self.state.changed.notified();
            {
                let mut progress = lock(&self.state.progress);
                if progress.history.truncated {
                    return Err(ExecuteError::HistoryFull);
                }
                if let Some(execution) = &progress.execution
                    && execution.pending == 0
                {
                    let failed = execution.failed;
                    // Close the observation window under the dispatch lock.
                    progress.execution = None;
                    return if failed {
                        Err(ExecuteError::DeliveryFailed)
                    } else {
                        Ok(())
                    };
                }
            }
            changed.await;
        }
    }
}

impl SessionState {
    fn record(&self, activity: Activity) {
        lock(&self.progress).history.record(activity);
        self.changed.notify_waiters();
    }

    fn begin_execution<E, F>(
        &self,
        track_deliveries: bool,
    ) -> Result<ExecutionGuard<'_>, ExecuteError<E, F>> {
        let mut progress = lock(&self.progress);
        if progress.execution.is_some() {
            return Err(ExecuteError::AlreadyExecuting);
        }
        if progress.history.truncated {
            return Err(ExecuteError::HistoryFull);
        }
        progress.generation = progress.generation.wrapping_add(1);
        progress.execution = Some(Execution {
            generation: progress.generation,
            track_deliveries,
            pending: 0,
            failed: false,
        });
        Ok(ExecutionGuard {
            state: self,
            generation: progress.generation,
            history_start: progress.history.records.len(),
        })
    }
}

impl ActivityHistory {
    fn record(&mut self, activity: Activity) {
        if self.records.len() == HISTORY_CAPACITY {
            self.truncated = true;
        } else {
            self.records.push(activity);
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
