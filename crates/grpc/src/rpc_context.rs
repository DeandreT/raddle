use tokio::sync::watch;
use tokio::time::Instant;
use uuid::Uuid;

use crate::telemetry::TraceContext;

/// A local RPC deadline and cancellation signal, supplied to the typed handler.
/// Cancellation does not undo completed effects and does not stop other RPCs.
#[derive(Clone, Debug)]
pub struct RpcContext {
    deadline: Instant,
    cancelled: watch::Sender<bool>,
    correlation_id: Option<Uuid>,
    pub(crate) trace: Option<TraceContext>,
}

impl RpcContext {
    pub(crate) fn new(deadline: Instant, correlation_id: Option<Uuid>) -> Self {
        let (cancelled, _) = watch::channel(false);
        Self {
            deadline,
            cancelled,
            correlation_id,
            trace: None,
        }
    }

    /// The monotonic local deadline, capped by server policy and grpc-timeout.
    pub fn deadline(&self) -> Instant {
        self.deadline
    }
    /// An optional UUID from the initial correlation metadata. It is diagnostic
    /// input and must not be used to authenticate the caller or select a tenant.
    pub fn correlation_id(&self) -> Option<Uuid> {
        self.correlation_id
    }
    /// Whether the RPC's future has been cancelled or its deadline has elapsed.
    pub fn is_cancelled(&self) -> bool {
        *self.cancelled.borrow() || Instant::now() >= self.deadline
    }
    /// Waits for cancellation or deadline without spawning a task.
    pub async fn cancelled(&self) {
        let mut receiver = self.cancelled.subscribe();
        tokio::select! {
            _ = receiver.wait_for(|cancelled| *cancelled) => {},
            _ = tokio::time::sleep_until(self.deadline) => {},
        }
    }

    pub(crate) fn cancel(&self) {
        self.cancelled.send_replace(true);
    }
}

pub(crate) struct CancelOnDrop {
    context: RpcContext,
    armed: bool,
}

impl CancelOnDrop {
    pub(crate) fn new(context: RpcContext) -> Self {
        Self {
            context,
            armed: true,
        }
    }
    pub(crate) fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if self.armed {
            self.context.cancel();
        }
    }
}
