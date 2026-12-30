use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::http::StatusCode;
use tokio::sync::Notify;
use tokio::time::{Instant, timeout_at};

use super::Problem;
use crate::Principal;

/// Admission algorithms, with immediate rejection unless queuing is configured.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum RateAlgorithm {
    /// Fixed window beginning on a partition's first request.
    Fixed {
        /// Requests per window.
        permits: u32,
        /// Window length.
        window: Duration,
    },
    /// Exact rolling timestamp window (at most `permits` timestamps retained).
    Sliding {
        /// Requests per rolling window.
        permits: u32,
        /// Rolling window length.
        window: Duration,
    },
    /// Continuously replenished bucket, initially full.
    TokenBucket {
        /// Maximum tokens, and initial burst.
        capacity: u32,
        /// Tokens replenished per period.
        refill: u32,
        /// Replenishment period.
        period: Duration,
    },
    /// Simultaneously executing requests per partition.
    Concurrency {
        /// Maximum in-flight requests; permit drops on completion/cancellation.
        permits: u32,
    },
}

/// Which verified attributes share a quota within a named policy.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
#[non_exhaustive]
pub enum RatePartition {
    /// Separate quotas per tenant and subject, plus one anonymous quota.
    #[default]
    Principal,
    /// One quota per tenant, plus one anonymous quota.
    Tenant,
    /// One quota for everyone, including anonymous callers.
    Shared,
}

/// Problem response for exhausted capacity, overflow and expired queue waits.
#[derive(Clone, Copy, Debug, Default)]
#[non_exhaustive]
pub enum RateRejection {
    /// HTTP 429.
    #[default]
    TooManyRequests,
    /// HTTP 503.
    ServiceUnavailable,
}

/// Named bounded policy, shared by the endpoints explicitly referencing it.
#[derive(Clone, Debug)]
pub struct RatePolicy {
    pub(crate) name: String,
    limiter: RateLimiter,
    partition: RatePartition,
    rejection: RateRejection,
}

impl RatePolicy {
    /// Creates a named policy; route `None` explicitly exempts that endpoint.
    pub fn new(name: &str, limiter: RateLimiter) -> Result<Self, Problem> {
        if name.is_empty() || name.len() > 128 {
            return Err(Problem::invalid("rate policy name"));
        }
        Ok(Self {
            name: name.into(),
            limiter,
            partition: RatePartition::default(),
            rejection: RateRejection::default(),
        })
    }

    /// Selects a partition scheme. Each scheme has its own quota namespace.
    #[must_use]
    pub fn partition_by(mut self, partition: RatePartition) -> Self {
        self.partition = partition;
        self
    }

    /// Selects the problem status for this route's rate refusals.
    #[must_use]
    pub fn reject_with(mut self, rejection: RateRejection) -> Self {
        self.rejection = rejection;
        self
    }

    fn rejected(&self) -> Problem {
        Problem::new(match self.rejection {
            RateRejection::TooManyRequests => StatusCode::TOO_MANY_REQUESTS,
            RateRejection::ServiceUnavailable => StatusCode::SERVICE_UNAVAILABLE,
        })
    }

    pub(crate) async fn admit(&self, principal: Option<&Principal>) -> Result<RateGuard, Problem> {
        let (tenant, subject) = match (self.partition, principal) {
            (RatePartition::Principal, Some(p)) => (p.tenant(), p.subject()),
            (RatePartition::Tenant, Some(p)) => (p.tenant(), ""),
            _ => ("", ""),
        };
        let key = (
            self.name.clone(),
            self.partition,
            tenant.into(),
            subject.into(),
        );
        let mut waiter = None;
        loop {
            let wake_at = self.try_admit(&key, &mut waiter)?;
            let Some(wake_at) = wake_at else {
                return Ok(RateGuard {
                    limiter: self.limiter.clone(),
                    key,
                });
            };
            let pending = waiter.as_ref().ok_or_else(Problem::internal)?;
            // Only the head needs a refill timer. Notify retains a release that
            // races with registration of the future after the lock is dropped.
            let _ = timeout_at(wake_at, pending.notify.notified()).await;
        }
    }

    // None means admitted. Otherwise retry on notification or at the given time.
    fn try_admit(
        &self,
        key: &Key,
        waiter: &mut Option<Waiter>,
    ) -> Result<Option<Instant>, Problem> {
        let limiter = &self.limiter;
        let mut state = limiter.inner.lock().map_err(|_| Problem::internal())?;
        let now = Instant::now();
        if waiter.as_ref().is_some_and(|w| now >= w.deadline) {
            return Err(self.rejected());
        }
        if state.partitions.len() >= limiter.identities && !state.partitions.contains_key(key) {
            state.partitions.retain(|_, p| {
                p.active > 0 || !p.queue.is_empty() || now.duration_since(p.last) < limiter.idle
            });
            if state.partitions.len() >= limiter.identities {
                return Err(self.rejected());
            }
        }
        let State {
            partitions,
            queued,
            sequence,
        } = &mut *state;
        let partition = partitions
            .entry(key.clone())
            .or_insert_with(|| Partition::new(now, &limiter.algorithm));
        let head = partition.queue.first_key_value().map(|(&id, _)| id);
        let retry = if head == waiter.as_ref().map(|w| w.id) {
            match partition.acquire(&limiter.algorithm, now) {
                Ok(()) => return Ok(None),
                Err(delay) => delay,
            }
        } else {
            None
        };
        let Some(queue) = &limiter.queue else {
            return Err(self.rejected());
        };
        if waiter.is_none() {
            if *queued >= queue.total || partition.queue.len() >= queue.per_partition {
                return Err(self.rejected());
            }
            *sequence = sequence.checked_add(1).ok_or_else(Problem::internal)?;
            let notify = Arc::new(Notify::new());
            partition.queue.insert(*sequence, notify.clone());
            *queued += 1;
            *waiter = Some(Waiter {
                limiter: limiter.clone(),
                key: key.clone(),
                id: *sequence,
                notify,
                deadline: now + queue.max_wait,
            });
        }
        let deadline = waiter.as_ref().ok_or_else(Problem::internal)?.deadline;
        Ok(Some(
            retry.map_or(deadline, |delay| deadline.min(now + delay)),
        ))
    }
}

type Key = (String, RatePartition, String, String);

#[derive(Clone, Debug)]
struct Queue {
    per_partition: usize,
    total: usize,
    max_wait: Duration,
}

/// Finite partition table shared by all clones.
#[derive(Clone)]
pub struct RateLimiter {
    inner: Arc<Mutex<State>>,
    algorithm: RateAlgorithm,
    identities: usize,
    idle: Duration,
    queue: Option<Queue>,
}
impl std::fmt::Debug for RateLimiter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RateLimiter")
            .field("algorithm", &self.algorithm)
            .field("identities", &self.identities)
            .field("idle", &self.idle)
            .field("queue", &self.queue)
            .finish_non_exhaustive()
    }
}
#[derive(Debug, Default)]
struct State {
    partitions: HashMap<Key, Partition>,
    queued: usize,
    sequence: u64,
}
#[derive(Debug)]
struct Partition {
    started: Instant,
    last: Instant,
    count: u32,
    times: VecDeque<Instant>,
    credit: u128,
    active: u32,
    queue: BTreeMap<u64, Arc<Notify>>,
}

pub(crate) struct RateGuard {
    limiter: RateLimiter,
    key: Key,
}

struct Waiter {
    limiter: RateLimiter,
    key: Key,
    id: u64,
    notify: Arc<Notify>,
    deadline: Instant,
}

// The same handoff runs on admission, timeout and future cancellation.
impl Drop for Waiter {
    fn drop(&mut self) {
        if let Ok(mut state) = self.limiter.inner.lock()
            && let Some(p) = state.partitions.get_mut(&self.key)
        {
            let head = p
                .queue
                .first_key_value()
                .is_some_and(|(&id, _)| id == self.id);
            p.queue.remove(&self.id);
            let next = if head { p.next() } else { None };
            state.queued -= 1;
            drop(state);
            if let Some(next) = next {
                next.notify_one();
            }
        }
    }
}

impl RateLimiter {
    /// Rejects invalid/unbounded configurations. Idle partitions are reclaimed;
    /// active concurrency permits are never evicted, avoiding admission bypass.
    pub fn new(
        algorithm: RateAlgorithm,
        identities: usize,
        idle: Duration,
    ) -> Result<Self, Problem> {
        let valid = match algorithm {
            RateAlgorithm::Fixed { permits, window }
            | RateAlgorithm::Sliding { permits, window } => {
                permits > 0 && permits <= 100_000 && !window.is_zero() && window <= idle
            }
            RateAlgorithm::TokenBucket {
                capacity,
                refill,
                period,
            } => {
                capacity > 0
                    && capacity <= 100_000
                    && refill > 0
                    && !period.is_zero()
                    && period <= idle
                    && u128::from(capacity) * period.as_nanos()
                        <= idle.as_nanos() * u128::from(refill)
            }
            RateAlgorithm::Concurrency { permits } => permits > 0 && permits <= 100_000,
        };
        if !valid
            || identities == 0
            || identities > 100_000
            || idle.is_zero()
            || idle > Duration::from_secs(86400)
        {
            return Err(Problem::invalid("rate policy"));
        }
        // Sliding windows retain at most one million timestamps in total.
        if matches!(algorithm,RateAlgorithm::Sliding{permits,..} if identities.saturating_mul(permits as usize)>1_000_000)
        {
            return Err(Problem::invalid("rate memory bound"));
        }
        Ok(Self {
            inner: Arc::new(Mutex::new(State::default())),
            algorithm,
            identities,
            idle,
            queue: None,
        })
    }

    /// Like [`Self::new`], with FIFO waits per partition and a shared limit
    /// across all partitions and policy names. Both limits must be positive,
    /// `per_partition <= total <= 100_000`, and the wait at most one day.
    pub fn queued(
        algorithm: RateAlgorithm,
        identities: usize,
        idle: Duration,
        per_partition: usize,
        total: usize,
        max_wait: Duration,
    ) -> Result<Self, Problem> {
        if per_partition == 0
            || per_partition > total
            || total > 100_000
            || max_wait.is_zero()
            || max_wait > Duration::from_secs(86400)
        {
            return Err(Problem::invalid("rate queue"));
        }
        let mut limiter = Self::new(algorithm, identities, idle)?;
        limiter.queue = Some(Queue {
            per_partition,
            total,
            max_wait,
        });
        Ok(limiter)
    }
}

impl Partition {
    fn new(now: Instant, algorithm: &RateAlgorithm) -> Self {
        let credit = match *algorithm {
            RateAlgorithm::TokenBucket {
                capacity, period, ..
            } => u128::from(capacity) * period.as_nanos(),
            _ => 0,
        };
        Self {
            started: now,
            last: now,
            count: 0,
            times: VecDeque::new(),
            credit,
            active: 0,
            queue: BTreeMap::new(),
        }
    }

    fn next(&self) -> Option<Arc<Notify>> {
        self.queue
            .first_key_value()
            .map(|(_, notify)| notify.clone())
    }

    // An exhausted time-based quota returns the exact delay until its next
    // permit. Concurrency waits solely for a guard release.
    fn acquire(&mut self, algorithm: &RateAlgorithm, now: Instant) -> Result<(), Option<Duration>> {
        let now = now.max(self.last);
        let elapsed = now - self.last;
        self.last = now;
        match *algorithm {
            RateAlgorithm::Fixed { permits, window } => {
                if now - self.started >= window {
                    self.started = now;
                    self.count = 0;
                }
                if self.count >= permits {
                    return Err(Some(window - (now - self.started)));
                }
                self.count += 1;
            }
            RateAlgorithm::Sliding { permits, window } => {
                while self
                    .times
                    .front()
                    .is_some_and(|time| now.duration_since(*time) >= window)
                {
                    self.times.pop_front();
                }
                if self.times.len() >= permits as usize
                    && let Some(first) = self.times.front()
                {
                    return Err(Some(window - (now - *first)));
                }
                self.times.push_back(now);
            }
            RateAlgorithm::TokenBucket {
                capacity,
                refill,
                period,
            } => {
                // A token costs one period in nanoseconds. Retain fractions
                // exactly, even across many unsuccessful attempts.
                let cost = period.as_nanos();
                let refill = u128::from(refill);
                self.credit =
                    (self.credit + elapsed.as_nanos() * refill).min(u128::from(capacity) * cost);
                if self.credit < cost {
                    let nanos = (cost - self.credit).div_ceil(refill);
                    // Validated periods never exceed one day.
                    return Err(Some(Duration::from_nanos(nanos as u64)));
                }
                self.credit -= cost;
            }
            RateAlgorithm::Concurrency { permits } => {
                if self.active >= permits {
                    return Err(None);
                }
                self.active += 1;
            }
        }
        Ok(())
    }
}

impl Drop for RateGuard {
    fn drop(&mut self) {
        if matches!(self.limiter.algorithm, RateAlgorithm::Concurrency { .. })
            && let Ok(mut state) = self.limiter.inner.lock()
            && let Some(partition) = state.partitions.get_mut(&self.key)
        {
            partition.active = partition.active.saturating_sub(1);
            let next = partition.next();
            drop(state);
            if let Some(next) = next {
                next.notify_one();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use futures_util::FutureExt;
    use tokio::time::advance;

    const SECOND: Duration = Duration::from_secs(1);
    const ONE: RateAlgorithm = RateAlgorithm::Concurrency { permits: 1 };

    #[test]
    fn validates_queue_and_total_memory_bounds() {
        for (per, total, wait) in [
            (0, 1, SECOND),
            (2, 1, SECOND),
            (1, 100_001, SECOND),
            (1, 1, Duration::ZERO),
            (1, 1, Duration::MAX),
        ] {
            assert!(RateLimiter::queued(ONE, 1, SECOND, per, total, wait).is_err());
        }
        let sliding = RateAlgorithm::Sliding {
            permits: 100_000,
            window: SECOND,
        };
        assert!(RateLimiter::queued(sliding, 11, SECOND, 1, 1, SECOND).is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn fifo_prevents_barging_and_releases_cancelled_positions() {
        let limiter = RateLimiter::queued(ONE, 2, SECOND, 3, 3, SECOND * 5).unwrap();
        let policy = RatePolicy::new("a", limiter.clone()).unwrap();
        let other = RatePolicy::new("b", limiter.clone()).unwrap();
        let active = policy.admit(None).await.unwrap();
        let mut first = Box::pin(policy.admit(None));
        let mut middle = Box::pin(policy.admit(None));
        let mut last = Box::pin(policy.admit(None));
        assert!(first.as_mut().now_or_never().is_none());
        assert!(middle.as_mut().now_or_never().is_none());
        assert!(last.as_mut().now_or_never().is_none());
        let independent = other.admit(None).await.unwrap();
        assert_eq!(other.admit(None).await.err().unwrap().status, 429);
        drop(middle);
        drop(active);
        advance(SECOND * 2).await;
        // A notified head and a live permit both prevent idle reclamation.
        let third = RatePolicy::new("c", limiter).unwrap();
        assert_eq!(third.admit(None).await.err().unwrap().status, 429);
        let mut newcomer = Box::pin(policy.admit(None));
        assert!(newcomer.as_mut().now_or_never().is_none());
        assert!(last.as_mut().now_or_never().is_none());
        drop(first);
        let next = last.await.unwrap();
        assert!(newcomer.as_mut().now_or_never().is_none());
        let (admitted, ()) = tokio::join!(biased; newcomer, async { drop(next) });
        drop(admitted.unwrap());
        drop(independent);
        assert!(third.admit(None).await.is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn timeout_wins_at_deadline_and_hands_off_to_next_waiter() {
        let limiter = RateLimiter::queued(ONE, 1, SECOND, 2, 2, SECOND * 2).unwrap();
        let policy = RatePolicy::new("a", limiter)
            .unwrap()
            .reject_with(RateRejection::ServiceUnavailable);
        let active = policy.admit(None).await.unwrap();
        let mut first = Box::pin(policy.admit(None));
        assert!(first.as_mut().now_or_never().is_none());
        advance(SECOND).await;
        let mut next = Box::pin(policy.admit(None));
        assert!(next.as_mut().now_or_never().is_none());
        advance(SECOND).await;
        drop(active);
        assert_eq!(first.await.err().unwrap().status, 503);
        let _active = next.await.unwrap();
        assert_eq!(policy.admit(None).await.err().unwrap().status, 503);
    }

    #[tokio::test(start_paused = true)]
    async fn timed_queues_wake_at_refill_without_external_traffic() {
        for algorithm in [
            RateAlgorithm::Fixed {
                permits: 1,
                window: SECOND,
            },
            RateAlgorithm::Sliding {
                permits: 1,
                window: SECOND,
            },
            RateAlgorithm::TokenBucket {
                capacity: 1,
                refill: 1,
                period: SECOND,
            },
        ] {
            let limiter = RateLimiter::queued(algorithm, 1, SECOND, 2, 2, SECOND * 3).unwrap();
            let policy = RatePolicy::new("a", limiter).unwrap();
            let now = Instant::now();
            drop(policy.admit(None).await.unwrap());
            let mut first = Box::pin(policy.admit(None));
            let mut second = Box::pin(policy.admit(None));
            assert!(first.as_mut().now_or_never().is_none());
            assert!(second.as_mut().now_or_never().is_none());
            advance(Duration::from_millis(999)).await;
            assert!(first.as_mut().now_or_never().is_none());
            drop(first.await.unwrap());
            assert_eq!(now.elapsed(), SECOND);
            drop(second.await.unwrap());
            assert_eq!(now.elapsed(), SECOND * 2);
        }
    }

    #[tokio::test]
    async fn partition_modes_only_use_verified_principals() {
        let limiter = RateLimiter::new(ONE, 8, SECOND).unwrap();
        let policy = RatePolicy::new("a", limiter).unwrap();
        let alice = Principal::try_new("t", "alice", [crate::Permission::Invoke]).unwrap();
        let bob = Principal::try_new("t", "bob", [crate::Permission::Invoke]).unwrap();
        let _alice = policy.admit(Some(&alice)).await.unwrap();
        let _bob = policy.admit(Some(&bob)).await.unwrap();
        let tenant = policy.clone().partition_by(RatePartition::Tenant);
        let _tenant = tenant.admit(Some(&alice)).await.unwrap();
        assert!(tenant.admit(Some(&bob)).await.is_err());
        assert!(tenant.admit(None).await.is_ok());
        let shared = policy.partition_by(RatePartition::Shared);
        let _anonymous = shared.admit(None).await.unwrap();
        assert!(shared.admit(Some(&alice)).await.is_err());
    }

    #[test]
    fn exact_fixed_sliding_and_token_reset_boundaries_use_monotonic_time() {
        for algorithm in [
            RateAlgorithm::Fixed {
                permits: 1,
                window: Duration::from_secs(1),
            },
            RateAlgorithm::Sliding {
                permits: 1,
                window: Duration::from_secs(1),
            },
            RateAlgorithm::TokenBucket {
                capacity: 1,
                refill: 1,
                period: Duration::from_secs(1),
            },
        ] {
            let now = Instant::now();
            let mut partition = Partition::new(now, &algorithm);
            partition.acquire(&algorithm, now).unwrap();
            for millis in [999, 500, 999] {
                assert_eq!(
                    partition.acquire(&algorithm, now + Duration::from_millis(millis)),
                    Err(Some(Duration::from_millis(1)))
                );
            }
            partition
                .acquire(&algorithm, now + Duration::from_secs(1))
                .unwrap();
        }
    }

    #[test]
    fn bucket_idle_reclamation_cannot_refill_faster_than_the_real_bucket() {
        assert!(
            RateLimiter::new(
                RateAlgorithm::TokenBucket {
                    capacity: 100,
                    refill: 1,
                    period: Duration::from_secs(1)
                },
                1,
                Duration::from_secs(1)
            )
            .is_err()
        );
    }
}
