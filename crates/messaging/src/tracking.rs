//! In-process message activity for tests of ordinary application bus handlers.

use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};
use std::time::Duration;

use raddle::wire::WireMessage;
use tokio::sync::Notify;
use uuid::Uuid;

use crate::{BusError, MessageContext, QueueError};

const HISTORY_CAPACITY: usize = 1024;

/// A recorded point in a decoded message's local handler execution.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ActivityKind {
    /// The decoded message reached the registered handler pipeline.
    Received,
    /// The handler finished successfully.
    Succeeded,
    /// The handler failed, panicked, or exceeded its execution deadline.
    Failed,
    /// The handler pipeline returned an explicit cancellation.
    Cancelled,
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

/// One bounded, bus-wide history of ordinary local handler executions.
///
/// The session records decoded executions that start while it is active and
/// retains up to 1024 records. It neither drives nor drains queues. Other
/// origins and conversations on this bus can satisfy the same typed wait.
pub struct TrackedSession {
    state: Arc<SessionState>,
    tracker: Arc<ActivityTracker>,
}

impl TrackedSession {
    /// Returns the observed history so far, including after a wait times out.
    pub fn history(&self) -> ActivityHistory {
        lock(&self.state.history).clone()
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
                let history = lock(&self.state.history);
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
        let envelope = context.envelope();
        let activity = Activity {
            kind: ActivityKind::Received,
            message_id: envelope.id(),
            contract: envelope.contract().into(),
            version: envelope.version(),
            correlation_id: envelope.correlation_id(),
            causation_id: envelope.causation_id(),
        };
        session.record(activity.clone());
        Some(ObservedHandler {
            session: Arc::downgrade(&session),
            activity,
        })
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
    history: Mutex<ActivityHistory>,
    changed: Notify,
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
