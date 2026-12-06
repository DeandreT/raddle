//! In-process message activity for explicitly tracked buses and receiving endpoints.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};
use std::time::Duration;

use raddle::wire::WireMessage;
use tokio::sync::Notify;
use uuid::Uuid;

use crate::{BusError, MessageBus, MessageContext, QueueError};

const HISTORY_CAPACITY: usize = 1024;

pub(crate) type ActivityFilter = Arc<dyn Fn(&str, &MessageContext) -> bool + Send + Sync>;

/// Observation filters for a tracking session. Models wire contracts and
/// local endpoint aliases rather than runtime assemblies. A filter affects
/// both the entry and the outcome of matching executions, and missing handlers.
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

/// A recorded point in local message dispatch or handler execution.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ActivityKind {
    /// The message reached the registered handler pipeline.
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
}

/// Payload-free activity observed at a bus.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct Activity {
    /// Point in local execution.
    pub kind: ActivityKind,
    /// Configured receiving endpoint alias.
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
    /// The history filled before any matching outcome was recorded.
    #[error("tracked message history is full")]
    HistoryFull,
    /// The selected bus was not enrolled in this session.
    #[error("bus is not enrolled in this tracking session")]
    BusNotTracked,
}

/// One bounded history of local handler executions and missing handlers
/// across enrolled buses.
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
        lock(&self.state.history).clone()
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
        tokio::time::timeout(timeout, self.wait::<M>(bus_id))
            .await
            .map_err(|_| WaitError::TimedOut {
                contract: M::NAME,
                version: M::VERSION,
            })?
    }

    async fn wait<M: WireMessage>(&self, bus_id: Uuid) -> Result<Activity, WaitError> {
        let mut inspected = 0;
        loop {
            // Notify's broadcast generation is captured before inspecting history.
            let changed = self.state.changed.notified();
            {
                let history = lock(&self.state.history);
                if let Some(record) = history.records[inspected..].iter().find(|record| {
                    record.bus_id == bus_id
                        && record.contract == M::NAME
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
            history: Mutex::default(),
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
        if options.ignores.iter().any(matches)
            || (!options.include_bus_ignored && self.ignores.iter().any(matches))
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
    history: Mutex<ActivityHistory>,
    changed: Notify,
    options: TrackingOptions,
}

impl SessionState {
    fn record(&self, activity: Activity) {
        let mut history = lock(&self.history);
        if history.truncated {
            return;
        }
        if history.records.len() == HISTORY_CAPACITY {
            history.truncated = true;
        } else {
            history.records.push(activity);
        }
        drop(history);
        self.changed.notify_waiters();
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
