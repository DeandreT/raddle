use std::time::Duration;

use chrono::{DateTime, Utc};
use raddle::transport::Transport;
use tokio::time::{Instant, timeout_at};

use super::OutboxWorker;
use crate::{Error, Store};

/// Result of one explicitly triggered outbox recovery pass.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct OutboxRecoveryReport {
    /// Committed claims observed by this pass, including failed sends.
    pub claimed: usize,
    /// Eligible work observed after the last batch, including locked rows.
    /// False on a skipped pass because no eligibility scan was run.
    pub remaining: bool,
    /// Another recovery pass held this store's lock. No jobs were examined.
    pub skipped: bool,
    /// The time budget stopped the pass before it could drain eligible work.
    pub timed_out: bool,
}

impl OutboxRecoveryReport {
    /// Whether a later pass could do more work. This does not count future retries.
    pub fn has_more_work(&self) -> bool {
        self.remaining || self.skipped || self.timed_out
    }
}

impl<T: Transport> OutboxWorker<T> {
    /// Runs a caller-triggered recovery pass against one PostgreSQL outbox.
    ///
    /// Cooperating passes contend on a nonblocking database lock scoped to the
    /// jobs table. Use a pool with at least two connections and reserve this API
    /// for externally driven recovery, rather than scheduling ordinary outbox
    /// workers alongside it. The pass lock coordinates only calls to this API.
    ///
    /// Each batch claims up to `batch_size` sends (1–256) and terminalizes at
    /// most that many expired or exhausted rows separately. Due times and stale
    /// leases use a PostgreSQL cutoff sampled at the start; retries and leases
    /// that become eligible later belong to a later pass. The pass starts no
    /// new batch after `max_duration` (1 ms–1 hour); an admitted batch settles
    /// normally, including the configured publish timeout. A batch that makes
    /// no progress stops the pass even if its read sees locked work. Callers
    /// should cap repeated passes so contention cannot spin indefinitely.
    pub async fn run_recovery_pass(
        &self,
        batch_size: u32,
        max_duration: Duration,
    ) -> Result<OutboxRecoveryReport, Error> {
        if !(1..=256).contains(&batch_size)
            || !(Duration::from_millis(1)..=Duration::from_secs(3600)).contains(&max_duration)
            || self.store.pool.options().get_max_connections() < 2
        {
            return Err(Error::Invalid(
                "invalid outbox recovery pass bounds or pool size",
            ));
        }
        let deadline = Instant::now() + max_duration;
        let lock = timeout_at(deadline, async {
            let mut guard = self
                .store
                .pool
                .begin_with("BEGIN ISOLATION LEVEL READ COMMITTED")
                .await?;
            sqlx::query(
                "SELECT set_config('statement_timeout','2s',true),
                        set_config('idle_in_transaction_session_timeout','0',true)",
            )
            .execute(&mut *guard)
            .await?;
            let (acquired, cutoff): (bool, DateTime<Utc>) = sqlx::query_as(
                "SELECT pg_try_advisory_xact_lock(hashtextextended(
                    'raddle-outbox-recovery:' || 'raddle_jobs'::regclass::oid::text, 0)),
                    clock_timestamp()",
            )
            .fetch_one(&mut *guard)
            .await?;
            Ok::<_, sqlx::Error>((guard, acquired, cutoff))
        })
        .await;
        let Ok(lock) = lock else {
            return Ok(OutboxRecoveryReport {
                timed_out: true,
                ..OutboxRecoveryReport::default()
            });
        };
        let (mut guard, acquired, cutoff) = lock?;
        let mut report = OutboxRecoveryReport {
            skipped: !acquired,
            ..OutboxRecoveryReport::default()
        };
        if acquired {
            let lease = self.policy.timeout() + Duration::from_secs(5);
            let mut now = cutoff;
            loop {
                if Instant::now() >= deadline {
                    report.timed_out = true;
                    break;
                }
                let (claims, terminalized) = self
                    .store
                    .claim_outbox_recovery(batch_size, lease, now, cutoff)
                    .await?;
                let claimed = self.publish_claims(claims, None, true).await?;
                report.claimed += claimed;
                now = sqlx::query_scalar("SELECT clock_timestamp()")
                    .fetch_one(&mut *guard)
                    .await?;
                report.remaining =
                    Store::outbox_recovery_remaining(&mut guard, cutoff, now).await?;
                if !report.remaining || (claimed == 0 && terminalized == 0) {
                    break;
                }
            }
        }
        guard.rollback().await?;
        Ok(report)
    }
}
