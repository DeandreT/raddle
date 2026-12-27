use std::collections::{BTreeMap, VecDeque};
use std::num::NonZeroU32;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::time::Instant;

use crate::PolicyErrorCode;

// Gregorian 0001-01-01T00:00:00Z, the origin for Wolverine's UTC ticks.
const UTC_ORIGIN_TO_UNIX: Duration = Duration::from_secs(62_135_596_800);

/// In-process quota algorithms, not distributed admission promises.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QuotaKind {
    /// Discrete refill of a bounded bucket every period.
    TokenBucket {
        /// Maximum accumulated tokens.
        capacity: u32,
        /// Tokens added per refill period.
        refill: u32,
        /// Refill period, measured from monotonic zero.
        period: Duration,
    },
    /// Aligned monotonic windows beginning at zero.
    FixedWindow {
        /// Maximum admissions per window.
        permits: u32,
        /// Window size, aligned to monotonic zero.
        window: Duration,
    },
    /// Exact sliding window with at most `permits` retained timestamps.
    SlidingWindow {
        /// Maximum admissions in any rolling window.
        permits: u32,
        /// Rolling window duration.
        window: Duration,
    },
    /// RAII permits released on success, error, or dropped future.
    Concurrency {
        /// Maximum simultaneously live permits.
        permits: u32,
    },
}
struct State {
    last: Duration,
    anchor: Duration,
    used: u64,
    tokens: u32,
    times: VecDeque<Duration>,
}

#[derive(Clone)]
enum Clock {
    Elapsed(Arc<Mutex<Option<Instant>>>),
    Utc(Arc<dyn Fn() -> SystemTime + Send + Sync>),
}

/// One shared, bounded quota state. Clones share admission atomically.
#[derive(Clone)]
pub struct Quota {
    kind: QuotaKind,
    state: Arc<Mutex<State>>,
    clock: Clock,
}

/// Successful permit or a deterministic retry time (None for concurrency).
pub enum QuotaAdmission {
    /// Admission consumed one permit.
    Granted(QuotaPermit),
    /// No work should execute; a driver must retain/reschedule its delivery.
    Limited {
        /// Next known eligibility time, or None until another permit drops.
        retry_at: Option<Duration>,
    },
}

/// Result of adding a quantity to a fixed-window counter.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FixedWindowAcquisition {
    /// Whether the new count is within the configured limit.
    pub allowed: bool,
    /// Total requested this window, including denied acquisitions. Saturates at `u64::MAX`.
    pub current_count: u64,
    /// End of this window on denial, in the caller's elapsed time.
    pub retry_at: Option<Duration>,
}

/// Concurrency admission is returned by Drop; time quotas remain consumed.
pub struct QuotaPermit {
    release: Option<Arc<Mutex<State>>>,
}
impl Drop for QuotaPermit {
    fn drop(&mut self) {
        if let Some(state) = &self.release {
            // Poisoning fails closed on future admissions rather than granting
            // capacity from state whose invariants may have been interrupted.
            if let Ok(mut state) = state.lock() {
                state.used = state.used.saturating_sub(1);
            }
        }
    }
}
impl Quota {
    /// Validates bounds. Every queue and token count is limited to one million.
    pub fn new(kind: QuotaKind) -> Result<Self, PolicyErrorCode> {
        Self::with_clock(kind, Clock::Elapsed(Arc::new(Mutex::new(None))))
    }

    /// Creates an in-process fixed window aligned to UTC from 0001-01-01.
    /// Managed endpoint policies sample the system clock when admitting work.
    pub fn fixed_window_utc(permits: u32, window: Duration) -> Result<Self, PolicyErrorCode> {
        Self::fixed_window_utc_with_clock(permits, window, SystemTime::now)
    }

    /// Uses a supplied wall clock for UTC window admission. The clock is called
    /// under the quota lock; it must return promptly and must not call the quota.
    /// A backwards wall-clock step defers admission until the previous sample
    /// is reached, so a past window cannot gain fresh capacity.
    pub fn fixed_window_utc_with_clock(
        permits: u32,
        window: Duration,
        clock: impl Fn() -> SystemTime + Send + Sync + 'static,
    ) -> Result<Self, PolicyErrorCode> {
        Self::with_clock(
            QuotaKind::FixedWindow { permits, window },
            Clock::Utc(Arc::new(clock)),
        )
    }

    fn with_clock(kind: QuotaKind, clock: Clock) -> Result<Self, PolicyErrorCode> {
        let (capacity, duration) = match kind {
            QuotaKind::TokenBucket {
                capacity,
                refill,
                period,
            } => {
                if refill == 0 || refill > capacity {
                    return Err(PolicyErrorCode);
                }
                (capacity, Some(period))
            }
            QuotaKind::FixedWindow { permits, window }
            | QuotaKind::SlidingWindow { permits, window } => (permits, Some(window)),
            QuotaKind::Concurrency { permits } => (permits, None),
        };
        if capacity == 0 || capacity > 1_000_000 || duration.is_some_and(|d| d.is_zero()) {
            return Err(PolicyErrorCode);
        }
        Ok(Self {
            kind,
            clock,
            state: Arc::new(Mutex::new(State {
                last: Duration::ZERO,
                anchor: Duration::ZERO,
                used: 0,
                tokens: capacity,
                times: VecDeque::new(),
            })),
        })
    }
    /// Acquires using one quota-owned clock shared by all clones.
    /// Sampling and admission are serialized together, so competing endpoints
    /// cannot present different clock origins or out-of-order observations.
    /// Returns the admission and its sampled time; subtract that time from a
    /// limited `retry_at` when translating into an endpoint's scheduling clock.
    /// Elapsed quotas establish zero on first use. UTC quotas report time
    /// since 0001-01-01T00:00:00Z. Do not mix with explicit elapsed acquisitions.
    pub fn acquire_current(&self) -> Result<(QuotaAdmission, Duration), PolicyErrorCode> {
        match &self.clock {
            Clock::Elapsed(clock) => {
                let mut clock = clock.lock().map_err(|_| PolicyErrorCode)?;
                let now = clock.get_or_insert_with(Instant::now).elapsed();
                Ok((self.acquire(now)?, now))
            }
            Clock::Utc(clock) => {
                let mut state = self.state.lock().map_err(|_| PolicyErrorCode)?;
                let origin = UNIX_EPOCH
                    .checked_sub(UTC_ORIGIN_TO_UNIX)
                    .ok_or(PolicyErrorCode)?;
                let now = clock()
                    .duration_since(origin)
                    .map_err(|_| PolicyErrorCode)?;
                if now < state.last {
                    return Ok((
                        QuotaAdmission::Limited {
                            retry_at: Some(state.last),
                        },
                        now,
                    ));
                }
                state.last = now;
                Ok((self.acquire_at(&mut state, now)?, now))
            }
        }
    }
    /// Acquires at an explicit elapsed time. Rejects UTC quotas and backwards
    /// clocks. No waiting queue is allocated on rejection.
    pub fn acquire(&self, now: Duration) -> Result<QuotaAdmission, PolicyErrorCode> {
        let mut state = self.state_at(now)?;
        self.acquire_at(&mut state, now)
    }

    fn acquire_at(
        &self,
        state: &mut State,
        now: Duration,
    ) -> Result<QuotaAdmission, PolicyErrorCode> {
        let retry_at = match self.kind {
            QuotaKind::Concurrency { permits } => {
                if state.used == u64::from(permits) {
                    return Ok(QuotaAdmission::Limited { retry_at: None });
                }
                state.used += 1;
                return Ok(QuotaAdmission::Granted(QuotaPermit {
                    release: Some(self.state.clone()),
                }));
            }
            QuotaKind::TokenBucket {
                capacity,
                refill,
                period,
            } => {
                let periods = now.saturating_sub(state.anchor).as_nanos() / period.as_nanos();
                if periods > 0 {
                    state.tokens = (u128::from(state.tokens)
                        + periods.saturating_mul(u128::from(refill)))
                    .min(u128::from(capacity)) as u32;
                    let remainder = now.saturating_sub(state.anchor).as_nanos() % period.as_nanos();
                    state.anchor = now
                        .checked_sub(from_nanos(remainder)?)
                        .ok_or(PolicyErrorCode)?;
                }
                if state.tokens > 0 {
                    state.tokens -= 1;
                    return Ok(QuotaAdmission::Granted(QuotaPermit { release: None }));
                }
                Some(state.anchor.checked_add(period).ok_or(PolicyErrorCode)?)
            }
            QuotaKind::FixedWindow { permits, window } => {
                let result = fixed_window(state, now, window, permits, NonZeroU32::MIN)?;
                if result.allowed {
                    return Ok(QuotaAdmission::Granted(QuotaPermit { release: None }));
                }
                result.retry_at
            }
            QuotaKind::SlidingWindow { permits, window } => {
                while state
                    .times
                    .front()
                    .is_some_and(|t| now.saturating_sub(*t) >= window)
                {
                    state.times.pop_front();
                }
                if state.times.len() < permits as usize {
                    state.times.push_back(now);
                    return Ok(QuotaAdmission::Granted(QuotaPermit { release: None }));
                }
                Some(
                    state
                        .times
                        .front()
                        .ok_or(PolicyErrorCode)?
                        .checked_add(window)
                        .ok_or(PolicyErrorCode)?,
                )
            }
        };
        Ok(QuotaAdmission::Limited { retry_at })
    }

    /// Adds a positive quantity to this fixed window and returns its decision.
    ///
    /// Windows align to zero on the caller's elapsed clock, just as in
    /// [`Self::acquire`]. Use the same clock for all clones and do not mix with
    /// [`Self::acquire_current`]. Denial records the full quantity without
    /// waiting or scheduling. UTC quotas, other algorithms and backwards time fail.
    pub fn acquire_quantity(
        &self,
        now: Duration,
        quantity: NonZeroU32,
    ) -> Result<FixedWindowAcquisition, PolicyErrorCode> {
        let QuotaKind::FixedWindow { permits, window } = self.kind else {
            return Err(PolicyErrorCode);
        };
        let mut state = self.state_at(now)?;
        fixed_window(&mut state, now, window, permits, quantity)
    }

    pub(crate) fn uses_utc_clock(&self) -> bool {
        matches!(self.clock, Clock::Utc(_))
    }

    fn state_at(&self, now: Duration) -> Result<MutexGuard<'_, State>, PolicyErrorCode> {
        if self.uses_utc_clock() {
            return Err(PolicyErrorCode);
        }
        let mut state = self.state.lock().map_err(|_| PolicyErrorCode)?;
        if now < state.last {
            return Err(PolicyErrorCode);
        }
        state.last = now;
        Ok(state)
    }
}

fn fixed_window(
    state: &mut State,
    now: Duration,
    window: Duration,
    permits: u32,
    quantity: NonZeroU32,
) -> Result<FixedWindowAcquisition, PolicyErrorCode> {
    let anchor = now
        .checked_sub(from_nanos(now.as_nanos() % window.as_nanos())?)
        .ok_or(PolicyErrorCode)?;
    if anchor != state.anchor {
        state.anchor = anchor;
        state.used = 0;
    }
    state.used = state.used.saturating_add(u64::from(quantity.get()));
    let allowed = state.used <= u64::from(permits);
    let retry_at = if allowed {
        None
    } else {
        Some(anchor.checked_add(window).ok_or(PolicyErrorCode)?)
    };
    Ok(FixedWindowAcquisition {
        allowed,
        current_count: state.used,
        retry_at,
    })
}
fn from_nanos(nanos: u128) -> Result<Duration, PolicyErrorCode> {
    let seconds = u64::try_from(nanos / 1_000_000_000).map_err(|_| PolicyErrorCode)?;
    Ok(Duration::new(seconds, (nanos % 1_000_000_000) as u32))
}

/// Endpoint quotas override message quotas; each configured key owns bounded
/// state. No arbitrary incoming endpoint/header creates a new state entry.
#[derive(Default)]
pub struct ScopedQuotas {
    endpoints: BTreeMap<String, Quota>,
    messages: BTreeMap<String, Quota>,
}
impl ScopedQuotas {
    /// Adds a configured endpoint quota, refusing duplicates and >4096 keys.
    pub fn endpoint(&mut self, name: String, quota: Quota) -> Result<(), PolicyErrorCode> {
        insert(&mut self.endpoints, name, quota)
    }
    /// Adds a fallback contract quota shared across its configured callers.
    pub fn message(&mut self, name: String, quota: Quota) -> Result<(), PolicyErrorCode> {
        insert(&mut self.messages, name, quota)
    }
    /// Gets the existing scoped state without allocating or trusting headers.
    pub fn select(&self, endpoint: &str, contract: &str) -> Option<&Quota> {
        self.endpoints
            .get(endpoint)
            .or_else(|| self.messages.get(contract))
    }
}
fn insert(
    map: &mut BTreeMap<String, Quota>,
    name: String,
    quota: Quota,
) -> Result<(), PolicyErrorCode> {
    if name.is_empty() || name.len() > 256 || map.len() == 4096 || map.contains_key(&name) {
        return Err(PolicyErrorCode);
    }
    map.insert(name, quota);
    Ok(())
}
