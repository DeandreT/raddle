use std::sync::Mutex;

use raddle::{ExecutionContext, SubscriptionName};
use uuid::Uuid;

/// Application-selected diagnostic from one subscriber invocation.
#[derive(Debug)]
pub struct CaseEvent<T> {
    /// The event's application or wire identity.
    pub event_id: Uuid,
    /// The registered subscriber that made this observation.
    pub subscriber: SubscriptionName,
    /// Local execution, correlation and parent attribution.
    pub context: ExecutionContext,
    /// Typed diagnostic chosen by the fixture, such as a completion or refusal.
    pub outcome: T,
}

/// A diagnostic could not be retained.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum CaseEventsError {
    /// Recording would exceed the capacity selected for the case.
    #[error("case event capacity exhausted")]
    Full,
    /// A caller panicked while the collector held its lock.
    #[error("case events unavailable")]
    Unavailable,
}

/// Bounded diagnostics owned by one test case. Use a separate collector per
/// case and share it with that case's handlers, for example with `Arc`.
///
/// Handlers explicitly choose what to record. This does not install a global
/// observer or retain event payloads automatically.
pub struct CaseEvents<T> {
    capacity: usize,
    records: Mutex<Vec<CaseEvent<T>>>,
}

impl<T> CaseEvents<T> {
    /// Starts an empty collector without preallocating the requested capacity.
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            records: Mutex::new(Vec::new()),
        }
    }

    /// Appends one observation or reports overflow without overwriting evidence.
    pub fn record(&self, event: CaseEvent<T>) -> Result<(), CaseEventsError> {
        let mut records = self
            .records
            .lock()
            .map_err(|_| CaseEventsError::Unavailable)?;
        if records.len() == self.capacity {
            return Err(CaseEventsError::Full);
        }
        records.push(event);
        Ok(())
    }

    /// Takes the recorded observations in recording order. Across concurrently
    /// executing handlers that order is not registration or delivery order.
    pub fn take(&self) -> Result<Vec<CaseEvent<T>>, CaseEventsError> {
        let mut records = self
            .records
            .lock()
            .map_err(|_| CaseEventsError::Unavailable)?;
        Ok(std::mem::take(&mut *records))
    }
}
