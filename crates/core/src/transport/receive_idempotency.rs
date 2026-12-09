use std::collections::{HashSet, VecDeque};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use tokio::time::Instant;
use uuid::Uuid;

/// How the bound receiving endpoint handles deliveries.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ReceiveEndpointMode {
    /// The listener retains the native delivery until the handler resolves.
    NativeAck,
    /// The transport awaits inline handler completion.
    Inline,
    /// The transport hands off to a bounded volatile queue.
    Buffered,
    /// The transport hands off to durable custody.
    Durable,
    /// No transport delivery exists to settle.
    Local,
}

/// What the listener observed for the original delivery.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ReceiveSettlement {
    /// The native successful completion operation succeeded.
    ConfirmedCompletion,
    /// Native terminal rejection, termination, or dead-letter settlement succeeded.
    ConfirmedTerminal,
    /// The original can be retried, requeued, or redelivered.
    Retry,
    /// The listener could not establish final settlement.
    Uncertain,
}

/// Invalid receive idempotency configuration.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum ReceiveIdempotencyError {
    /// A nonzero window and capacity are required.
    #[error("receive idempotency requires a nonzero window and capacity")]
    InvalidBounds,
    /// A local-only queue does not settle broker deliveries.
    #[error("receive idempotency requires a transport receiving endpoint")]
    LocalQueue,
}

/// Retention bounds for completed deliveries on one non-durable broker listener.
#[derive(Clone, Copy, Debug)]
pub struct ReceiveIdempotency {
    window: Duration,
    capacity: usize,
}

impl ReceiveIdempotency {
    /// Sets a nonzero retention window and maximum number of remembered IDs.
    /// When full, the listener forgets the oldest terminal ID first.
    pub fn new(window: Duration, capacity: usize) -> Result<Self, ReceiveIdempotencyError> {
        if window.is_zero() || capacity == 0 {
            return Err(ReceiveIdempotencyError::InvalidBounds);
        }
        Ok(Self { window, capacity })
    }
}

impl Default for ReceiveIdempotency {
    fn default() -> Self {
        Self {
            window: Duration::from_secs(5 * 60),
            capacity: 100_000,
        }
    }
}

/// Process-local memory of terminal wire IDs at one receiver registration.
///
/// Build once, keep across reconnects for that registration, and consult only
/// after validating the delivery and resolving its trusted endpoint. The guard
/// does not reserve IDs for in-flight work. Concurrent duplicates can still run.
pub struct ReceiveGuard {
    terminal: Option<Mutex<TerminalDeliveries>>,
}

impl ReceiveGuard {
    /// Resolves the option before starting intake. Durable receivers warn and
    /// keep their usual inbox behavior. A local-only queue rejects the option.
    pub fn new(
        endpoint: &str,
        mode: ReceiveEndpointMode,
        settings: Option<ReceiveIdempotency>,
    ) -> Result<Self, ReceiveIdempotencyError> {
        let terminal = match (mode, settings) {
            (_, None) => None,
            (ReceiveEndpointMode::Local, Some(_)) => {
                return Err(ReceiveIdempotencyError::LocalQueue);
            }
            (ReceiveEndpointMode::Durable, Some(_)) => {
                tracing::warn!(endpoint, "receive idempotency ignored for durable endpoint");
                None
            }
            (_, Some(settings)) => Some(Mutex::new(TerminalDeliveries::new(settings))),
        };
        Ok(Self { terminal })
    }

    /// Returns whether the caller should settle this copy without dispatching it.
    pub fn contains(&self, id: Uuid) -> bool {
        let duplicate = self.terminal.as_ref().is_some_and(|terminal| {
            terminal
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .contains(id)
        });
        if duplicate {
            tracing::debug!("suppressed terminal native delivery");
        }
        duplicate
    }

    /// Records a terminal observation only after settlement of the original.
    /// Handler success, a dead-letter copy, or admission alone is not settlement.
    pub fn settled(&self, id: Uuid, settlement: ReceiveSettlement) {
        if matches!(
            settlement,
            ReceiveSettlement::ConfirmedCompletion | ReceiveSettlement::ConfirmedTerminal
        ) && let Some(terminal) = &self.terminal
        {
            terminal
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remember_terminal(id);
        }
    }
}

/// Only called after decoding and origin validation on the bound endpoint.
/// Checking a duplicate never extends its retention window.
struct TerminalDeliveries {
    settings: ReceiveIdempotency,
    ids: HashSet<Uuid>,
    terminal_order: VecDeque<(Instant, Uuid)>,
}

impl TerminalDeliveries {
    fn new(settings: ReceiveIdempotency) -> Self {
        Self {
            settings,
            ids: HashSet::new(),
            terminal_order: VecDeque::new(),
        }
    }

    fn contains(&mut self, id: Uuid) -> bool {
        self.prune(Instant::now());
        self.ids.contains(&id)
    }

    fn remember_terminal(&mut self, id: Uuid) {
        let now = Instant::now();
        self.prune(now);
        if self.ids.contains(&id) {
            return;
        }
        if self.terminal_order.len() == self.settings.capacity
            && let Some((_, oldest)) = self.terminal_order.pop_front()
        {
            self.ids.remove(&oldest);
        }
        self.ids.insert(id);
        self.terminal_order.push_back((now, id));
    }

    fn prune(&mut self, now: Instant) {
        while let Some((terminal_at, id)) = self.terminal_order.front()
            && now.duration_since(*terminal_at) >= self.settings.window
        {
            self.ids.remove(id);
            self.terminal_order.pop_front();
        }
    }
}
