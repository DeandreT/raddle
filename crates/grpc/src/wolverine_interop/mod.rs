//! Opt-in Wolverine V6.62.0 gRPC (`G1`, `G2`) and body-codec (`C1`–`C5`) interop adapters.
//!
//! All items sit strictly behind `feature = "wolverine-interop"` (default disabled) and leave
//! native `raddle.v1.Dispatch`, `raddle.peer.v1.Peer`, and default descriptor sets untouched.

pub mod contracts;
pub mod protocol;
pub mod telemetry;
pub mod transport;

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Utc};
use raddle_serialization::wolverine::WolverineError;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

/// Payload-free failure across opt-in Wolverine gRPC interop adapters.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum GrpcInteropError {
    /// Wire framing, alias, codec, or policy error.
    #[error(transparent)]
    Wire(#[from] WolverineError),
    /// Native Raddle envelope validation or decode error.
    #[error("native envelope error")]
    Envelope,
    /// Invalid local gRPC interop configuration or URI.
    #[error("invalid Wolverine gRPC interop configuration")]
    Configuration,
    /// Underlying gRPC HTTP/2 channel connection failure.
    #[error("gRPC transport connection failed")]
    Transport,
    /// Remote gRPC server returned a non-OK status.
    #[error("gRPC call failed with status: {0}")]
    Status(Box<tonic::Status>),
    /// Response envelope failed `conversation_id`, `is_response`, or inner `FailureAcknowledgement`
    /// request-ID correlation checks.
    #[error("Wolverine gRPC reply correlation or protocol mismatch")]
    CorrelationMismatch,
    /// Compiled protobuf descriptor failed normalized wire comparison.
    #[error("protobuf wire descriptor mismatch")]
    DescriptorMismatch,
}

impl From<tonic::Status> for GrpcInteropError {
    fn from(status: tonic::Status) -> Self {
        Self::Status(Box::new(status))
    }
}

/// Recorded business effect witness for G1, G2, and C1–C5 gRPC operations.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GrpcEffectRecord {
    /// Interop profile identifier (e.g., `"g1"`, `"g2-lookup"`, `"g2-read"`, `"c3"`).
    pub profile: String,
    /// Authenticated tenant bound by the mounted service.
    pub tenant: String,
    /// Stable deduplication identifier (envelope ID or request metadata ID).
    pub request_id: String,
    /// Resolved Wolverine wire alias or gRPC method path.
    pub message_type: String,
    /// Observed sensor or name field.
    pub sensor: String,
    /// Observed sequence number.
    pub sequence: u32,
    /// Optional observed UTF-8 note text.
    pub note: Option<String>,
    /// Optional observed correlation or peer identifier.
    pub correlation_id: Option<String>,
    /// UTC timestamp when the business effect was recorded.
    pub recorded_at: DateTime<Utc>,
}

/// Thread-safe deduplicating business witness ledger for gRPC interop tests.
#[derive(Clone, Default)]
pub struct GrpcWitnessLedger {
    inner: Arc<Mutex<LedgerState>>,
}

#[derive(Default)]
struct LedgerState {
    seen: BTreeSet<(String, String, String)>,
    effects: Vec<GrpcEffectRecord>,
}

impl GrpcWitnessLedger {
    /// Creates an empty witness ledger.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Records a business effect if `(profile, tenant, request_id)` has not been recorded yet.
    pub fn try_record(&self, record: GrpcEffectRecord) -> bool {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let key = (
            record.profile.clone(),
            record.tenant.clone(),
            record.request_id.clone(),
        );
        if guard.seen.insert(key) {
            guard.effects.push(record);
            true
        } else {
            false
        }
    }

    /// Returns a point-in-time snapshot of all recorded effects.
    #[must_use]
    pub fn snapshot(&self) -> Vec<GrpcEffectRecord> {
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.effects.clone()
    }

    /// Returns the count of deduplicated business effects recorded.
    #[must_use]
    pub fn effect_count(&self) -> usize {
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.effects.len()
    }
}

/// Cancellable pre-effect barrier proving handler cancellation independently of client disposal.
#[derive(Clone)]
pub struct GrpcBarrier {
    inner: Arc<BarrierInner>,
}

struct BarrierInner {
    armed_key: Mutex<Option<String>>,
    generation: watch::Sender<u64>,
    entered: AtomicBool,
    cancelled: AtomicUsize,
}

impl Default for GrpcBarrier {
    fn default() -> Self {
        Self::new()
    }
}

impl GrpcBarrier {
    /// Creates an unarmed barrier.
    #[must_use]
    pub fn new() -> Self {
        let (generation, _) = watch::channel(0u64);
        Self {
            inner: Arc::new(BarrierInner {
                armed_key: Mutex::new(None),
                generation,
                entered: AtomicBool::new(false),
                cancelled: AtomicUsize::new(0),
            }),
        }
    }

    /// Arms the barrier for `key`.
    pub fn arm(&self, key: impl Into<String>) {
        let mut armed = self
            .inner
            .armed_key
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *armed = Some(key.into());
        self.inner.entered.store(false, Ordering::SeqCst);
    }

    /// Disarms the barrier and wakes any suspended waiters.
    pub fn release(&self) {
        let mut armed = self
            .inner
            .armed_key
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *armed = None;
        let next = self.inner.generation.borrow().wrapping_add(1);
        let _ = self.inner.generation.send(next);
    }

    /// Returns `true` once a handler has entered the armed barrier.
    #[must_use]
    pub fn is_entered(&self) -> bool {
        self.inner.entered.load(Ordering::SeqCst)
    }

    /// Returns how many waiters were cancelled while paused at this barrier.
    #[must_use]
    pub fn cancelled_count(&self) -> usize {
        self.inner.cancelled.load(Ordering::SeqCst)
    }

    /// Suspends while `key` is armed; dropping the future early records server cancellation.
    pub async fn wait_if_armed(&self, key: &str) {
        let mut rx = self.inner.generation.subscribe();
        let should_wait = {
            let armed = self
                .inner
                .armed_key
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            armed.as_deref() == Some(key)
        };
        if !should_wait {
            return;
        }
        self.inner.entered.store(true, Ordering::SeqCst);
        let mut guard = CancelGuard {
            inner: Arc::clone(&self.inner),
            completed: false,
        };
        loop {
            let still_armed = {
                let armed = self
                    .inner
                    .armed_key
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                armed.as_deref() == Some(key)
            };
            if !still_armed || rx.changed().await.is_err() {
                guard.completed = true;
                return;
            }
        }
    }
}

struct CancelGuard {
    inner: Arc<BarrierInner>,
    completed: bool,
}

impl Drop for CancelGuard {
    fn drop(&mut self) {
        if !self.completed {
            self.inner.cancelled.fetch_add(1, Ordering::SeqCst);
        }
    }
}
