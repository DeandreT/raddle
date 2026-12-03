//! In-process message activity for tests of ordinary application bus handlers.

use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};
use std::time::Duration;

use raddle::wire::{Envelope, WireMessage};
use tokio::sync::Notify;
use uuid::Uuid;

use crate::{BusError, MessageContext, QueueError};

const HISTORY_CAPACITY: usize = 1024;

/// A recorded point in a local delivery or handler execution.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ActivityKind {
    /// A local delivery entered dispatch, before queue admission.
    Dispatched,
    /// The decoded message reached the registered handler pipeline.
    Received,
    /// The handler finished successfully.
    Succeeded,
    /// The handler failed, panicked, or exceeded its execution deadline.
    Failed,
    /// The handler pipeline returned an explicit cancellation.
    Cancelled,
    /// A delivery ended without a decoded handler outcome, such as when queue
    /// admission failed, the job was dropped, or its message could not be decoded.
    Abandoned,
}

/// Why an action-scoped wait did not complete successfully.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ExecuteError<E> {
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
}

/// Payload-free activity, in observation order within one bus.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct Activity {
    /// Point in local execution.
    pub kind: ActivityKind,
    /// Envelope identity.
    pub message_id: Uuid,
    /// The stable wire contract.
    pub contract: String,
    /// The exact wire version.
    pub version: u32,
    /// Envelope correlation, if present.
    pub correlation_id: Option<Uuid>,
    /// Envelope causation, if present.
    pub causation_id: Option<Uuid>,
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
    /// The history filled before any matching outcome was recorded.
    #[error("tracked message history is full")]
    HistoryFull,
}

/// One bounded, bus-wide history of ordinary local deliveries.
///
/// The session records decoded executions that start while it is active and
/// adds dispatch records during an action-scoped wait. It retains the first
/// 1024 records. It neither drives nor drains queues. Other origins and
/// conversations on this bus can satisfy the same typed wait.
pub struct TrackedSession {
    state: Arc<SessionState>,
    tracker: Arc<ActivityTracker>,
}

impl TrackedSession {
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
    /// Work begins counting at local dispatch to [`crate::BusBuilder::handle`],
    /// including work awaiting queue admission or handler entry. Work dispatched
    /// before this call is not counted. Bus clones share the observation window,
    /// without filtering by tenant, correlation, or causation. Scoped, durable,
    /// remote and request/reply work is outside this wait.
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
        let execution = self.state.begin_execution()?;
        let value = tokio::time::timeout(timeout, action)
            .await
            .map_err(|_| ExecuteError::ActionTimedOut)?
            .map_err(ExecuteError::Action)?;
        tokio::time::timeout(timeout, execution.wait_for_deliveries())
            .await
            .map_err(|_| ExecuteError::ActivityTimedOut)??;
        Ok(value)
    }

    /// Waits for the first success or failure with `M`'s exact contract and
    /// version, including outcomes already recorded in this session. Receipt
    /// and explicit cancellation do not satisfy the wait. Timeout does not
    /// stop the session or cancel application work.
    pub async fn wait_for_message<M: WireMessage>(
        &self,
        timeout: Duration,
    ) -> Result<Activity, WaitError> {
        tokio::time::timeout(timeout, self.wait::<M>())
            .await
            .map_err(|_| WaitError::TimedOut {
                contract: M::NAME,
                version: M::VERSION,
            })?
    }

    async fn wait<M: WireMessage>(&self) -> Result<Activity, WaitError> {
        let mut inspected = 0;
        loop {
            // Notify's broadcast generation is captured before inspecting history.
            let changed = self.state.changed.notified();
            {
                let progress = lock(&self.state.progress);
                let history = &progress.history;
                if let Some(record) = history.records[inspected..].iter().find(|record| {
                    record.contract == M::NAME
                        && record.version == M::VERSION
                        && matches!(record.kind, ActivityKind::Succeeded | ActivityKind::Failed)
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

impl Drop for TrackedSession {
    fn drop(&mut self) {
        *lock(self.tracker.active()) = None;
    }
}

#[derive(Default)]
pub(crate) struct ActivityTracker(OnceLock<Mutex<Option<Arc<SessionState>>>>);

impl ActivityTracker {
    fn active(&self) -> &Mutex<Option<Arc<SessionState>>> {
        self.0.get_or_init(Mutex::default)
    }

    pub(crate) fn start(self: &Arc<Self>) -> Result<TrackedSession, BusError> {
        let mut active = lock(self.active());
        if active.is_some() {
            return Err(BusError::Invalid("message tracking session already active"));
        }
        let state = Arc::new(SessionState::default());
        *active = Some(Arc::clone(&state));
        Ok(TrackedSession {
            state,
            tracker: Arc::clone(self),
        })
    }

    pub(crate) fn received(&self, context: &MessageContext) -> Option<ObservedHandler> {
        let session = Arc::clone(lock(self.0.get()?).as_ref()?);
        let activity = Activity::new(ActivityKind::Received, context.envelope());
        session.record(activity.clone());
        Some(ObservedHandler {
            session: Arc::downgrade(&session),
            activity,
        })
    }

    pub(crate) fn dispatched(&self, envelope: &Envelope) -> Option<PendingDelivery> {
        let session = Arc::clone(lock(self.0.get()?).as_ref()?);
        let mut progress = lock(&session.progress);
        let execution = progress.execution.as_mut()?;
        execution.pending += 1;
        let generation = execution.generation;
        let activity = Activity::new(ActivityKind::Dispatched, envelope);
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
}

impl Activity {
    fn new(kind: ActivityKind, envelope: &Envelope) -> Self {
        Self {
            kind,
            message_id: envelope.id(),
            contract: envelope.contract().into(),
            version: envelope.version(),
            correlation_id: envelope.correlation_id(),
            causation_id: envelope.causation_id(),
        }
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
    pub(crate) fn finished(mut self, result: Result<(), QueueError>) {
        if let Some(session) = self.session.upgrade() {
            self.activity.kind = match result {
                Ok(()) => ActivityKind::Succeeded,
                Err(QueueError::Cancelled) => ActivityKind::Cancelled,
                Err(_) => ActivityKind::Failed,
            };
            session.record(self.activity);
        }
    }
}

#[derive(Default)]
struct SessionState {
    progress: Mutex<Progress>,
    changed: Notify,
}

#[derive(Default)]
struct Progress {
    history: ActivityHistory,
    execution: Option<Execution>,
    generation: u64,
}

struct Execution {
    generation: u64,
    pending: usize,
    failed: bool,
}

struct ExecutionGuard<'a> {
    state: &'a SessionState,
    generation: u64,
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

    fn begin_execution<E>(&self) -> Result<ExecutionGuard<'_>, ExecuteError<E>> {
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
            pending: 0,
            failed: false,
        });
        Ok(ExecutionGuard {
            state: self,
            generation: progress.generation,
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
