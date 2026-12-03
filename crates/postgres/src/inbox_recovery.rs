//! Explicit, bounded maintenance of stale ordinary local inbox claims.

use std::time::Duration;

use chrono::{DateTime, Utc};
use sqlx::Row;

use crate::{Error, Store};

/// Position after the last examined lease in one tenant and destination scan.
/// Restart at `None` to revisit rows skipped because they were locked.
#[derive(Clone, Copy, Debug)]
pub struct InboxRecoveryCursor {
    lease_until: DateTime<Utc>,
    sequence: i64,
}

/// Confirmed committed results from one bounded recovery page.
#[derive(Debug)]
pub struct InboxRecoveryPage {
    /// Stale claims returned to Ready without incrementing their attempts.
    pub released: u32,
    /// Stale expired or exhausted claims moved to Dead.
    pub dead_lettered: u32,
    /// Candidates examined, including locked rows left alone.
    pub examined: u32,
    /// Continue this tenant and destination scan at the returned position.
    pub next: Option<InboxRecoveryCursor>,
}

impl Store {
    /// Recovers a page of stale claims for an authorized tenant and ordinary local destination.
    ///
    /// Use only for destinations owned by the legacy local worker. No handlers
    /// run in this call. A page examines 1–256 stale candidates plus one key
    /// for lookahead. Claims are aged by PostgreSQL, and live execution locks
    /// are skipped. Ready jobs, including scheduled jobs, remain untouched.
    /// Explicit batch membership and policy custody also stay untouched.
    /// The operation has a five-second budget and two-second SQL statements.
    ///
    /// The scan has no snapshot across calls. Finish the current pass before
    /// restarting at `None`. A timed-out commit has an unknown outcome;
    /// repeating this call does not requeue jobs that are already released.
    pub async fn recover_stale_inbox(
        &self,
        tenant: &str,
        destination: &str,
        after: Option<InboxRecoveryCursor>,
        limit: u32,
    ) -> Result<InboxRecoveryPage, Error> {
        if tenant.is_empty()
            || tenant.len() > 128
            || tenant.contains('\0')
            || !(1..=256).contains(&limit)
        {
            return Err(Error::Invalid("invalid inbox recovery bounds"));
        }
        raddle::SubscriptionName::try_new(destination)
            .map_err(|_| Error::Invalid("invalid recovery destination"))?;

        tokio::time::timeout(Duration::from_secs(5), async {
            let mut tx = self.pool.begin().await?;
            sqlx::query("SET LOCAL statement_timeout='2s'")
                .execute(&mut *tx)
                .await?;
            let row = sqlx::query(
                "WITH candidates AS MATERIALIZED (
                     SELECT j.id,j.lease_until,j.sequence,j.generation
                     FROM raddle_jobs j
                     WHERE j.tenant=$1 AND j.destination=$2 AND j.kind='local' AND j.status='active'
                       AND j.lease_until<=statement_timestamp() AND j.available_at<=statement_timestamp()
                       AND (j.lease_until,j.sequence)>
                           (COALESCE($3::timestamptz,'-infinity'::timestamptz),$4)
                       AND NOT EXISTS (SELECT 1 FROM raddle_endpoint_policy_pauses p WHERE p.destination=$2)
                       AND NOT EXISTS (SELECT 1 FROM raddle_policy_attempts p WHERE p.job_id=j.id)
                       AND NOT EXISTS (SELECT 1 FROM raddle_batch_members m WHERE m.job_id=j.id)
                     ORDER BY j.lease_until,j.sequence LIMIT ($5+1)
                 ), page AS MATERIALIZED (
                     SELECT * FROM candidates ORDER BY lease_until,sequence LIMIT $5
                 ), locked AS (
                     SELECT j.id, CASE
                         WHEN j.expires_at<=statement_timestamp() THEN 'expired'
                         WHEN j.attempts>=j.max_attempts THEN 'attempts-exhausted'
                     END AS terminal
                     FROM page p JOIN raddle_jobs j ON j.id=p.id
                     WHERE j.status='active' AND j.lease_until=p.lease_until AND j.generation=p.generation
                     ORDER BY p.lease_until,p.sequence FOR UPDATE OF j SKIP LOCKED
                 ), changed AS (
                     UPDATE raddle_jobs j
                     SET status=CASE WHEN l.terminal IS NULL THEN 'ready' ELSE 'dead' END,
                         owner=NULL,lease_until=NULL,
                         last_error=COALESCE(l.terminal,j.last_error)
                     FROM locked l WHERE j.id=l.id
                     RETURNING j.status
                 )
                 SELECT count(*) FILTER (WHERE status='ready') AS released,
                        count(*) FILTER (WHERE status='dead') AS dead_lettered,
                        (SELECT count(*) FROM page) AS examined,
                        (SELECT count(*)>$5 FROM candidates) AS more,
                        (SELECT lease_until FROM page ORDER BY lease_until DESC,sequence DESC LIMIT 1) AS last_lease,
                        (SELECT sequence FROM page ORDER BY lease_until DESC,sequence DESC LIMIT 1) AS last_sequence
                   FROM changed",
            )
            .bind(tenant)
            .bind(destination)
            .bind(after.map(|cursor| cursor.lease_until))
            .bind(after.map_or(0, |cursor| cursor.sequence))
            .bind(i64::from(limit))
            .fetch_one(&mut *tx)
            .await?;
            let next = if row.try_get("more")? {
                Some(InboxRecoveryCursor {
                    lease_until: row.try_get("last_lease")?,
                    sequence: row.try_get("last_sequence")?,
                })
            } else {
                None
            };
            let result = InboxRecoveryPage {
                released: row.try_get::<i64, _>("released")? as u32,
                dead_lettered: row.try_get::<i64, _>("dead_lettered")? as u32,
                examined: row.try_get::<i64, _>("examined")? as u32,
                next,
            };
            tx.commit().await?;
            Ok(result)
        })
        .await
        .map_err(|_| Error::InboxRecoveryTimeout)?
    }
}
