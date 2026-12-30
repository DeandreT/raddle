//! Explicit, bounded maintenance of stale ordinary local inbox claims.

use std::time::Duration;

use chrono::{DateTime, Utc};
use sqlx::Row;
use uuid::Uuid;

use crate::store::{DORMANT_INBOX, ORDINARY_INBOX_CUSTODY};
use crate::{Error, Store};

/// Unowned ordinary inbox deliveries at one tenant and address.
#[derive(Debug)]
pub struct ReadyInboxPage {
    /// Matching delivery count before the limit, from the same statement.
    pub total: i64,
    /// Delivery IDs in admission order. These are not ownership tokens.
    pub ids: Vec<uuid::Uuid>,
}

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
    /// Continue the same tenant and destination scan at this position.
    pub next: Option<InboxRecoveryCursor>,
}

// Check the custody markers again after acquiring the job locks. A policy or
// batch transaction may have committed a marker after the scan took its snapshot.
const ORDINARY_CUSTODY: &str =
    "NOT EXISTS (SELECT 1 FROM raddle_endpoint_policy_pauses p WHERE p.destination=j.destination)
     AND NOT EXISTS (SELECT 1 FROM raddle_policy_attempts p WHERE p.job_id=j.id)
     AND NOT EXISTS (SELECT 1 FROM raddle_batch_members m WHERE m.job_id=j.id)";

impl Store {
    /// Reads the first 1–256 due, unowned local inbox IDs without claiming them.
    ///
    /// Unpromoted bookings, expired and exhausted deliveries are excluded.
    /// This is an inventory view: locks and partition order still apply at dispatch.
    pub async fn ready_inbox(
        &self,
        tenant: &str,
        destination: &str,
        limit: u32,
    ) -> Result<ReadyInboxPage, Error> {
        if tenant.is_empty()
            || tenant.len() > 128
            || tenant.contains('\0')
            || !(1..=256).contains(&limit)
        {
            return Err(Error::Invalid("invalid ready inbox bounds"));
        }
        raddle::SubscriptionName::try_new(destination)
            .map_err(|_| Error::Invalid("invalid inbox destination"))?;
        let mut tx = self.pool.begin_with("BEGIN READ ONLY").await?;
        sqlx::query("SET LOCAL statement_timeout='2s'")
            .execute(&mut *tx)
            .await?;
        // Replay resets attempts but retains the generation from the first claim.
        let rows: Vec<(uuid::Uuid, i64)> = sqlx::query_as(&format!(
            "SELECT j.id,count(*) OVER () FROM raddle_jobs j
             WHERE j.tenant=$1 AND j.destination=$2 AND j.kind='local'
               AND {DORMANT_INBOX} AND {ORDINARY_INBOX_CUSTODY}
               AND (j.scheduled_contract IS NULL OR j.generation>0 OR j.attempts>0)
               AND j.available_at<=statement_timestamp() AND j.attempts<j.max_attempts
               AND (j.expires_at IS NULL OR j.expires_at>statement_timestamp())
             ORDER BY j.sequence LIMIT $3"
        ))
        .bind(tenant)
        .bind(destination)
        .bind(i64::from(limit))
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(ReadyInboxPage {
            total: rows.first().map_or(0, |row| row.1),
            ids: rows.into_iter().map(|row| row.0).collect(),
        })
    }

    /// Recovers one page for an authorized tenant and ordinary local destination.
    ///
    /// No handlers run. The page examines 1–256 stale claims and at most one
    /// lookahead key. PostgreSQL ages the claims and skips locked work. Ready,
    /// future, grouped, batch, policy-owned and non-local jobs remain untouched.
    /// The operation has a five-second budget and two-second SQL statements.
    ///
    /// Use a cursor only with its original tenant and destination. The scan
    /// has no snapshot across pages. A timed-out commit has an unknown outcome;
    /// retrying a page does not requeue claims that are already released.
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
            sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
                .execute(&mut *tx)
                .await?;
            sqlx::query("SET LOCAL statement_timeout='2s'")
                .execute(&mut *tx)
                .await?;
            let page = sqlx::query(&format!(
                "WITH candidates AS MATERIALIZED (
                     SELECT j.id,j.lease_until,j.sequence,j.owner,j.generation
                     FROM raddle_jobs j
                     WHERE j.tenant=$1 AND j.destination=$2 AND j.kind='local'
                       AND j.grouping_domain IS NULL AND j.status='active'
                       AND j.lease_until<=statement_timestamp() AND j.available_at<=statement_timestamp()
                       AND (j.lease_until,j.sequence)>
                           (COALESCE($3::timestamptz,'-infinity'::timestamptz),$4)
                       AND {ORDINARY_CUSTODY}
                     ORDER BY j.lease_until,j.sequence LIMIT ($5+1)
                 ), page AS MATERIALIZED (
                     SELECT * FROM candidates ORDER BY lease_until,sequence LIMIT $5
                 ), locked AS (
                     SELECT j.id FROM page p JOIN raddle_jobs j ON j.id=p.id
                     WHERE j.status='active' AND j.lease_until=p.lease_until
                       AND j.owner=p.owner AND j.generation=p.generation
                       AND j.available_at<=statement_timestamp()
                     ORDER BY p.lease_until,p.sequence FOR UPDATE OF j SKIP LOCKED
                 )
                 SELECT ARRAY(SELECT id FROM locked) AS locked,
                        (SELECT count(*) FROM page) AS examined,
                        (SELECT count(*)>$5 FROM candidates) AS more,
                        (SELECT lease_until FROM page ORDER BY lease_until DESC,sequence DESC LIMIT 1) AS last_lease,
                        (SELECT sequence FROM page ORDER BY lease_until DESC,sequence DESC LIMIT 1) AS last_sequence",
            ))
            .bind(tenant)
            .bind(destination)
            .bind(after.map(|cursor| cursor.lease_until))
            .bind(after.map_or(0, |cursor| cursor.sequence))
            .bind(i64::from(limit))
            .fetch_one(&mut *tx)
            .await?;
            let ids: Vec<Uuid> = page.try_get("locked")?;
            let (released, dead_lettered): (i64, i64) = sqlx::query_as(&format!(
                "WITH recovery AS (
                     SELECT j.id, CASE
                         WHEN j.expires_at<=statement_timestamp() THEN 'expired'
                         WHEN j.attempts>=j.max_attempts THEN 'attempts-exhausted'
                     END AS terminal
                     FROM raddle_jobs j
                     WHERE j.id=ANY($1) AND j.grouping_domain IS NULL AND {ORDINARY_CUSTODY}
                 ), changed AS (
                     UPDATE raddle_jobs j
                     SET status=CASE WHEN r.terminal IS NULL THEN 'ready' ELSE 'dead' END,
                         owner=NULL,lease_until=NULL,
                         last_error=COALESCE(r.terminal,j.last_error)
                     FROM recovery r WHERE j.id=r.id
                     RETURNING j.status
                 )
                 SELECT count(*) FILTER (WHERE status='ready'),
                        count(*) FILTER (WHERE status='dead')
                 FROM changed",
            ))
            .bind(&ids)
            .fetch_one(&mut *tx)
            .await?;
            let next = if page.try_get("more")? {
                Some(InboxRecoveryCursor {
                    lease_until: page.try_get("last_lease")?,
                    sequence: page.try_get("last_sequence")?,
                })
            } else {
                None
            };
            let result = InboxRecoveryPage {
                released: released as u32,
                dead_lettered: dead_lettered as u32,
                examined: page.try_get::<i64, _>("examined")? as u32,
                next,
            };
            tx.commit().await?;
            Ok(result)
        })
        .await
        .map_err(|_| Error::InboxRecoveryTimeout)?
    }
}
