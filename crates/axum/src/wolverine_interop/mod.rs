//! Opt-in Wolverine V6.62.0 HTTP, SignalR, and body-codec interoperability adapters.
//!
//! Everything in this module sits strictly behind `feature = "wolverine-interop"` (default off)
//! and leaves native Raddle HTTP, `/_raddle/*`, SignalR v1, and body-codec behavior unchanged.
//! Foreign envelope headers (`source`, `tenant-id`, `user-name`, `destination`, `reply-uri`)
//! never confer origin or tenant authority; authenticated identity is always bound by the
//! mounted endpoint or connection configuration.

pub mod codecs;
pub mod contracts;
pub mod http;
pub mod signalr;
pub mod transport;

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Utc};
use raddle_serialization::wolverine::WolverineError;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

/// Payload-free failure across opt-in Wolverine HTTP/SignalR/codec adapters.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum InteropError {
    /// Wire codec, framing, alias, or policy refusal.
    #[error(transparent)]
    Wire(#[from] WolverineError),
    /// Native Raddle envelope validation or decode error.
    #[error("native envelope error")]
    Envelope,
    /// Invalid local adapter configuration or endpoint URL.
    #[error("invalid Wolverine interop configuration")]
    Configuration,
    /// HTTP or WebSocket transport failure.
    #[error("Wolverine interop transport failed")]
    Transport,
    /// Remote peer returned a protocol-invalid or mismatched correlation reply.
    #[error("Wolverine peer protocol or correlation mismatch")]
    ProtocolMismatch,
    /// Peer returned an unexpected HTTP status code.
    #[error("unexpected HTTP status {0}")]
    UnexpectedStatus(u16),
    /// Remote peer returned a retryable `503 Service Unavailable`; retain original IDs.
    #[error("remote peer requested durable retry (HTTP 503)")]
    RetryableUnavailable,
    /// Remote SignalR hub rejected an invocation or closed the socket.
    #[error("SignalR hub rejected invocation or closed connection")]
    SignalRRejected,
    /// Operation exceeded its configured timeout budget.
    #[error("Wolverine interop operation timed out")]
    TimedOut,
}

/// Recorded business effect witness matching `Phase2.HttpGrpcSignalR.EffectRecord`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EffectRecord {
    /// Interop profile identifier (e.g., `"h1"`, `"h2"`, `"h3"`, `"s1"`).
    pub profile: String,
    /// Bound authenticated tenant that executed the business handler.
    pub tenant: String,
    /// Stable request or envelope identifier used for deduplication.
    pub request_id: String,
    /// Resolved Wolverine wire message alias.
    pub message_type: String,
    /// Sensor identifier observed by the business handler.
    pub sensor: String,
    /// Sequence number observed by the business handler.
    pub sequence: u32,
    /// Optional UTF-8 note text observed by the business handler.
    pub note: Option<String>,
    /// Optional correlation identifier observed by the business handler.
    pub correlation_id: Option<String>,
    /// UTC timestamp when the effect was committed.
    pub recorded_at: DateTime<Utc>,
}

/// Thread-safe business effect witness and SignalR client receipt ledger.
///
/// Deduplicates business effects by `(profile, tenant, request_id)` so retry tests can verify
/// exactly-once business impact independently of HTTP/WebSocket transport responses.
#[derive(Clone, Default)]
pub struct InteropWitnessLedger {
    inner: Arc<Mutex<LedgerState>>,
}

#[derive(Default)]
struct LedgerState {
    seen: BTreeSet<(String, String, String)>,
    effects: Vec<EffectRecord>,
    signalr_client_receipts: Vec<String>,
}

impl InteropWitnessLedger {
    /// Creates an empty witness ledger.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Records a business effect if `(profile, tenant, request_id)` has not yet been seen.
    ///
    /// Returns `true` when newly recorded and `false` on duplicate retry.
    pub fn try_record(&self, record: EffectRecord) -> bool {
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

    /// Appends one observed client-side SignalR receipt description.
    pub fn record_signalr_client_receipt(&self, summary: impl Into<String>) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.signalr_client_receipts.push(summary.into());
    }

    /// Returns a point-in-time copy of all recorded business effects.
    #[must_use]
    pub fn snapshot_effects(&self) -> Vec<EffectRecord> {
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.effects.clone()
    }

    /// Returns a point-in-time copy of recorded SignalR client receipts.
    #[must_use]
    pub fn snapshot_signalr_client_receipts(&self) -> Vec<String> {
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.signalr_client_receipts.clone()
    }

    /// Returns the total number of deduplicated business effects recorded.
    #[must_use]
    pub fn effect_count(&self) -> usize {
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.effects.len()
    }
}

/// Cancellable handler barrier distinguishing transport acceptance from handler completion.
///
/// Arming a key suspends matching handlers until [`Self::release`] is called or the calling
/// task/request is cancelled; dropping a suspended waiter increments [`Self::cancelled_count`]
/// with zero business side effects.
#[derive(Clone)]
pub struct InteropBarrier {
    inner: Arc<BarrierInner>,
}

struct BarrierInner {
    armed_key: Mutex<Option<String>>,
    generation: watch::Sender<u64>,
    entered: AtomicBool,
    cancelled: AtomicUsize,
}

impl Default for InteropBarrier {
    fn default() -> Self {
        Self::new()
    }
}

impl InteropBarrier {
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

    /// Arms the barrier for `key`. Handlers matching `key` will pause before side effects.
    pub fn arm(&self, key: impl Into<String>) {
        let mut armed = self
            .inner
            .armed_key
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *armed = Some(key.into());
        self.inner.entered.store(false, Ordering::SeqCst);
    }

    /// Releases any currently suspended waiters and disarms the barrier.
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

    /// Suspends while `key` is armed; increments [`Self::cancelled_count`] if dropped early.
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
        let mut guard = CancelCounterGuard {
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
            if !still_armed {
                guard.completed = true;
                return;
            }
            if rx.changed().await.is_err() {
                guard.completed = true;
                return;
            }
        }
    }
}

struct CancelCounterGuard {
    inner: Arc<BarrierInner>,
    completed: bool,
}

impl Drop for CancelCounterGuard {
    fn drop(&mut self) {
        if !self.completed {
            self.inner.cancelled.fetch_add(1, Ordering::SeqCst);
        }
    }
}
