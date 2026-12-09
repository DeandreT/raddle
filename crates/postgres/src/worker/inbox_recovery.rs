use std::time::Duration;

use chrono::{DateTime, Utc};

use super::Worker;
use crate::{
    DeliveryKind, Error,
    store::{DORMANT_INBOX, ORDINARY_INBOX_CUSTODY},
};

const INBOX_KINDS: [DeliveryKind; 3] = [
    DeliveryKind::Local,
    DeliveryKind::ExclusiveInbox,
    DeliveryKind::LeaderPinnedInbox,
];

/// Dormant inbox rows in one store, grouped by destination and custody kind.
#[derive(Debug, PartialEq, Eq)]
pub struct InboxRecoveryCount {
    /// The persisted receiving destination.
    pub destination: String,
    /// Ordinary local or listener-owned custody.
    pub kind: DeliveryKind,
    /// Full due, unowned count before paging and handler eligibility checks.
    pub count: i64,
}

/// One read-only recovery decision, tied to the worker and store that made it.
pub struct InboxRecoveryPlan<'a> {
    worker: &'a Worker,
    counts: Vec<InboxRecoveryCount>,
    commands: Vec<usize>,
}

impl Worker {
    /// Counts all due, unowned inbox rows in this worker's configured store.
    ///
    /// This is a store-wide maintenance read for a trusted worker, not a
    /// tenant-facing statistics API. It neither locks jobs nor claims them.
    /// The count includes listener-owned rows. Ordinary counts and dispatch
    /// exclude grouped, policy and batch custody; dispatch requires a registered
    /// destination. Rows at the same address can have different custody kinds.
    /// Partition order, expiry, attempt limits and locks are checked at dispatch.
    pub async fn plan_inbox_recovery(&self) -> Result<InboxRecoveryPlan<'_>, Error> {
        let rows = tokio::time::timeout(Duration::from_secs(2), async {
            let mut tx = self.store.pool.begin().await?;
            sqlx::query("SET TRANSACTION READ ONLY")
                .execute(&mut *tx)
                .await?;
            sqlx::query("SET LOCAL statement_timeout='2s'")
                .execute(&mut *tx)
                .await?;
            let rows: Vec<(String, String, i64)> = sqlx::query_as(&format!(
                "SELECT j.destination,j.kind,count(*) FROM raddle_jobs j
                 WHERE j.kind=ANY($1) AND {DORMANT_INBOX}
                   AND j.available_at<=statement_timestamp()
                   AND (j.kind<>'local' OR ({ORDINARY_INBOX_CUSTODY}))
                 GROUP BY j.destination,j.kind ORDER BY j.destination,j.kind",
            ))
            .bind(INBOX_KINDS.map(DeliveryKind::as_str).as_slice())
            .fetch_all(&mut *tx)
            .await?;
            tx.commit().await?;
            Ok::<_, sqlx::Error>(rows)
        })
        .await
        .map_err(|_| Error::Database(sqlx::Error::PoolTimedOut))??;
        let counts: Vec<_> = rows
            .into_iter()
            .map(|(destination, kind, count)| {
                let kind = INBOX_KINDS
                    .into_iter()
                    .find(|candidate| candidate.as_str() == kind)
                    .ok_or(Error::Invalid("invalid dormant inbox kind"))?;
                Ok(InboxRecoveryCount {
                    destination,
                    kind,
                    count,
                })
            })
            .collect::<Result<Vec<_>, Error>>()?;
        let registered = self.destinations();
        let commands = counts
            .iter()
            .enumerate()
            .filter(|(_, count)| {
                count.kind == DeliveryKind::Local
                    && registered.contains(&count.destination.as_str())
            })
            .map(|(index, _)| index)
            .collect();
        Ok(InboxRecoveryPlan {
            worker: self,
            counts,
            commands,
        })
    }
}

impl InboxRecoveryPlan<'_> {
    /// All counts observed by the check, including listener-owned custody.
    pub fn counts(&self) -> &[InboxRecoveryCount] {
        &self.counts
    }

    /// Ordinary destinations selected for recovery, with their full counts.
    /// Each count caps that destination's dispatch along with the page size.
    pub fn commands(&self) -> impl ExactSizeIterator<Item = &InboxRecoveryCount> {
        self.commands.iter().map(|&index| &self.counts[index])
    }

    /// Executes one page per command with the normal durable handler, at most
    /// the smaller of `page_size` and that destination's observed count.
    ///
    /// Counts are observations, not reservations. The store claims only rows
    /// still eligible at dispatch; an intervening claim or a lock can make a
    /// command do less work. Poll a fresh plan to continue. The ordinary
    /// worker's autonomous poll, stale release, and listener-owned recovery are
    /// separate operations. Returns observed claims, not successful handlers.
    pub async fn dispatch(self, page_size: u32) -> Result<usize, Error> {
        if !(1..=256).contains(&page_size) {
            return Err(Error::Invalid("invalid inbox recovery command page size"));
        }
        let mut observed = 0;
        let lease = self.worker.policy.timeout() + Duration::from_secs(5);
        for command in self.commands() {
            let limit = i64::from(page_size).min(command.count) as u32;
            let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
                .fetch_one(&self.worker.store.pool)
                .await?;
            let claims = self
                .worker
                .store
                .claim_dormant_local(&command.destination, limit, lease, now)
                .await?;
            observed += self.worker.execute_claims(claims, limit).await?;
        }
        Ok(observed)
    }
}
