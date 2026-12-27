use std::num::NonZeroU64;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use crate::Error;

struct Bucket {
    second: u64,
    tokens: u64,
}

struct Ledger {
    limit: NonZeroU64,
    window_seconds: u64,
    origin: Instant,
    clock: Box<dyn Fn() -> Instant + Send + Sync>,
    buckets: Mutex<Vec<Option<Bucket>>>,
}

/// Process-local recent token usage in bounded one-second buckets. Clones share
/// usage. The limiter counts actual reported usage and does not reserve future
/// spend, so already in-flight calls can still exceed the limit.
#[derive(Clone)]
pub struct TokenBudget(Arc<Ledger>);

impl TokenBudget {
    /// Tracks recent spend with the system's monotonic clock. Windows must be
    /// positive and at most 24 hours, rounded up to whole seconds.
    pub fn new(limit: NonZeroU64, window: Duration) -> Result<Self, Error> {
        Self::with_clock(limit, window, Instant::now)
    }

    /// Uses a caller-supplied monotonic clock, for example a test clock shared
    /// with a controlled fixture.
    pub fn with_clock(
        limit: NonZeroU64,
        window: Duration,
        clock: impl Fn() -> Instant + Send + Sync + 'static,
    ) -> Result<Self, Error> {
        if window.is_zero() || window > Duration::from_secs(86_400) {
            return Err(Error::Invalid("invalid model token budget window"));
        }
        let window_seconds = window.as_secs() + u64::from(window.subsec_nanos() != 0);
        let buckets = std::iter::repeat_with(|| None)
            .take(window_seconds as usize)
            .collect();
        Ok(Self(Arc::new(Ledger {
            limit,
            window_seconds,
            origin: clock(),
            clock: Box::new(clock),
            buckets: Mutex::new(buckets),
        })))
    }

    /// Samples accounted tokens, saturated at `u64::MAX`. Missing provider
    /// usage is not estimated or added to this count.
    pub fn tokens_in_window(&self) -> u64 {
        let buckets = self
            .0
            .buckets
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let second = self.current_second();
        buckets
            .iter()
            .flatten()
            .filter(|bucket| second.saturating_sub(bucket.second) < self.0.window_seconds)
            .fold(0_u64, |sum, bucket| sum.saturating_add(bucket.tokens))
    }

    pub(super) fn is_exhausted(&self) -> bool {
        self.tokens_in_window() >= self.0.limit.get()
    }

    pub(super) fn record(&self, tokens: u64) {
        let mut buckets = self
            .0
            .buckets
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let second = self.current_second();
        let index = (second % self.0.window_seconds) as usize;
        let bucket = buckets[index].get_or_insert(Bucket { second, tokens: 0 });
        if bucket.second != second {
            *bucket = Bucket { second, tokens: 0 };
        }
        bucket.tokens = bucket.tokens.saturating_add(tokens);
    }

    fn current_second(&self) -> u64 {
        (self.0.clock)()
            .saturating_duration_since(self.0.origin)
            .as_secs()
    }
}
