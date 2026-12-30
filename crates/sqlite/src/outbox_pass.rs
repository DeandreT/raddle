//! File-local exclusion for explicit outbox recovery. A job's generation and
//! lease remain the only authority to settle that job.
use std::{future::poll_fn, task::Poll, time::Duration};

use chrono::Utc;
use raddle::transport::Transport;
use sqlx::SqliteConnection;
use tokio::time::{Instant, sleep, timeout_at};
use uuid::Uuid;

use crate::{Error, OutboxWorker, Store};

#[cfg(test)]
mod tests;

const TTL: Duration = Duration::from_secs(20);

/// Progress of a single destination's explicit recovery pass.
#[derive(Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct OutboxRecoveryReport {
    /// Another pass held this database's lease. No job was examined.
    pub skipped: bool,
    /// The admission deadline elapsed before the pass observed an empty batch.
    pub timed_out: bool,
    /// The batch limit was reached. Another pass may find more work.
    pub limit_reached: bool,
    /// Claims observed, including failures and lost job ownership.
    pub claimed: u32,
    /// Expired or exhausted jobs retired before publication.
    pub terminalized: u32,
}

impl OutboxRecoveryReport {
    /// Whether another pass may be needed to drain this destination.
    /// A skipped, timed-out or batch-limited pass did not establish an empty
    /// batch. Even the last job can exhaust the limit. This does not check
    /// for future retries or work outside the pass's opening bounds.
    pub fn has_more_work(&self) -> bool {
        self.skipped || self.timed_out || self.limit_reached
    }
}

pub(crate) struct Lease {
    owner: String,
    ttl: Duration,
    pub(crate) deadline: Instant,
    pub(crate) cutoff: i64,
    pub(crate) last: i64,
}

impl Lease {
    async fn acquire(
        tx: &mut SqliteConnection,
        ttl: Duration,
        deadline: Instant,
    ) -> Result<Option<Self>, Error> {
        let owner = Uuid::new_v4().to_string();
        let cutoff = Utc::now().timestamp_millis();
        let acquired = sqlx::query(
            "INSERT INTO raddle_outbox_pass(singleton,owner,lease_until) VALUES(1,?,?)
             ON CONFLICT(singleton) DO UPDATE SET owner=excluded.owner,lease_until=excluded.lease_until
             WHERE raddle_outbox_pass.lease_until<=?",
        )
        .bind(&owner)
        .bind(cutoff + ttl.as_millis() as i64)
        .bind(cutoff)
        .execute(&mut *tx).await?;
        if acquired.rows_affected() == 0 {
            return Ok(None);
        }
        let last = sqlx::query_scalar("SELECT coalesce(max(sequence),0) FROM raddle_jobs")
            .fetch_one(&mut *tx)
            .await?;
        Ok(Some(Self {
            owner,
            ttl,
            cutoff,
            last,
            deadline,
        }))
    }

    // All clock samples follow BEGIN IMMEDIATE, including after a writer wait.
    pub(crate) async fn renew(&self, db: &mut SqliteConnection) -> Result<(), Error> {
        let now = Utc::now().timestamp_millis();
        let result = sqlx::query(
            "UPDATE raddle_outbox_pass SET lease_until=? WHERE owner=? AND lease_until>?",
        )
        .bind(now + self.ttl.as_millis() as i64)
        .bind(&self.owner)
        .bind(now)
        .execute(db)
        .await?;
        if result.rows_affected() != 1 {
            return Err(Error::StaleOutboxPass);
        }
        Ok(())
    }

    async fn heartbeat(&self, store: &Store) -> Result<(), Error> {
        loop {
            sleep(self.ttl / 4).await;
            let mut tx = store.pool.begin_with("BEGIN IMMEDIATE").await?;
            self.renew(&mut tx).await?;
            tx.commit().await?;
        }
    }

    async fn release(&self, store: &Store) -> Result<(), Error> {
        let mut tx = store.pool.begin_with("BEGIN IMMEDIATE").await?;
        let result = sqlx::query("DELETE FROM raddle_outbox_pass WHERE owner=? AND lease_until>?")
            .bind(&self.owner)
            .bind(Utc::now().timestamp_millis())
            .execute(&mut *tx)
            .await?;
        if result.rows_affected() != 1 {
            return Err(Error::StaleOutboxPass);
        }
        tx.commit().await?;
        Ok(())
    }
}

impl<T: Transport> OutboxWorker<T> {
    /// Runs up to `max_batches` (1–256) one-job batches for one remote alias.
    /// Each batch can also retire one expired or exhausted job. The opening
    /// sequence and time exclude new jobs, future bookings and later retries.
    ///
    /// `max_duration` (1 ms–1 hour) bounds admission. An admitted publication
    /// retains its worker timeout and settlement even if renewal fails. A
    /// renewal error stops further admission and is returned after that job.
    /// The file-wide lease excludes
    /// other passes, not ordinary workers. Cancellation drops renewal; after
    /// 20 seconds without renewal a successor can acquire the file. A send
    /// interrupted before settlement may reach the transport more than once.
    pub async fn run_recovery_pass(
        &self,
        destination: &str,
        max_batches: u32,
        max_duration: Duration,
    ) -> Result<OutboxRecoveryReport, Error> {
        raddle::SubscriptionName::try_new(destination)
            .map_err(|_| Error::Invalid("invalid destination"))?;
        if !(1..=256).contains(&max_batches)
            || !(Duration::from_millis(1)..=Duration::from_secs(3600)).contains(&max_duration)
        {
            return Err(Error::Invalid("invalid outbox pass bounds"));
        }
        self.run_pass(destination, max_batches, Instant::now() + max_duration, TTL)
            .await
    }

    async fn run_pass(
        &self,
        destination: &str,
        max_batches: u32,
        deadline: Instant,
        ttl: Duration,
    ) -> Result<OutboxRecoveryReport, Error> {
        let mut report = OutboxRecoveryReport::default();
        let Ok(tx) = timeout_at(deadline, self.store.pool.begin_with("BEGIN IMMEDIATE")).await
        else {
            report.timed_out = true;
            return Ok(report);
        };
        let mut tx = tx?;
        if Instant::now() >= deadline {
            tx.rollback().await?;
            report.timed_out = true;
            return Ok(report);
        }
        let Some(pass) = Lease::acquire(&mut tx, ttl, deadline).await? else {
            tx.rollback().await?;
            report.skipped = true;
            return Ok(report);
        };
        tx.commit().await?;
        let result = self
            .drain(&pass, destination, max_batches, &mut report)
            .await;
        let release = pass.release(&self.store).await;
        result?;
        release?;
        Ok(report)
    }

    async fn drain(
        &self,
        pass: &Lease,
        destination: &str,
        max_batches: u32,
        report: &mut OutboxRecoveryReport,
    ) -> Result<(), Error> {
        for _ in 0..max_batches {
            if Instant::now() >= pass.deadline {
                report.timed_out = true;
                return Ok(());
            }
            let (mut claims, terminal) = self
                .store
                .claim_pass(destination, self.timeout + Duration::from_secs(5), pass)
                .await?;
            report.terminalized += terminal as u32;
            let Some(job) = claims.pop() else {
                if terminal == 0 {
                    report.timed_out = Instant::now() >= pass.deadline;
                    return Ok(());
                }
                continue;
            };
            // Poll both futures together: settlement may need the very same
            // single-connection pool as renewal. No detached renewer survives.
            let mut work = std::pin::pin!(self.process_outbox(job));
            let mut renew = std::pin::pin!(pass.heartbeat(&self.store));
            let mut renewal_failure = None;
            poll_fn(|cx| {
                // A failed pass lease revokes new admission, not the job's
                // generation. Never poll the completed heartbeat again.
                if renewal_failure.is_none()
                    && let Poll::Ready(Err(error)) = renew.as_mut().poll(cx)
                {
                    renewal_failure = Some(error);
                }
                work.as_mut().poll(cx)
            })
            .await?;
            if let Some(error) = renewal_failure {
                return Err(error);
            }
            report.claimed += 1;
        }
        report.limit_reached = true;
        Ok(())
    }
}
