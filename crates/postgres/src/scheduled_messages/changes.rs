use chrono::{DateTime, Utc};

use super::ScheduledMessageQuery;
use crate::scheduled::valid_discard_audit;
use crate::{Error, Store};

/// Operation on future, unclaimed explicit bookings.
pub enum ScheduleChange<'a> {
    /// Retain discarded custody and record one audit per change.
    Cancel {
        /// Authorized operator.
        actor: &'a str,
        /// Reason for cancellation.
        reason: &'a str,
    },
    /// Move eligibility to a future instant strictly before any expiry.
    Reschedule(DateTime<Utc>),
}

/// Outcome of one bounded change, counted by delivery.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct ScheduleChangeResult {
    /// Committed changes.
    pub changed: u64,
    /// Due matches plus distinct named envelope IDs with no matching booking.
    pub too_late: u64,
    /// Selected rows skipped because of contention, drift or invalid target time.
    pub unavailable: u64,
    /// Future matches beyond the limit, excluding bookings already at the target.
    pub remaining: u64,
}

impl Store {
    /// Changes up to 100 future deliveries in due-time/insertion order.
    /// Authorize the tenant and operation independently. An exact group and
    /// query criteria intersect; at least one is required. Preview pagination
    /// is ignored. Multiple destinations may share an envelope ID.
    /// A future booking already at the requested PostgreSQL timestamp counts
    /// as found but consumes no slot and contributes to none of the counters.
    ///
    /// Only immutable metadata and the observed due time identify candidates.
    /// Locked or changed rows are not replaced. A commit error can be ambiguous.
    pub async fn change_scheduled_bookings(
        &self,
        tenant: &str,
        query: &ScheduledMessageQuery<'_>,
        group_id: Option<&str>,
        change: ScheduleChange<'_>,
        limit: u32,
    ) -> Result<ScheduleChangeResult, Error> {
        if !(1..=100).contains(&limit)
            || (group_id.is_none()
                && query.contract.is_none()
                && query.from.is_none()
                && query.through.is_none()
                && query.message_ids.is_empty()
                && query.saga_id.is_none())
        {
            return Err(Error::Invalid("invalid scheduled change selection"));
        }
        if let ScheduleChange::Cancel { actor, reason } = &change
            && !valid_discard_audit(actor, reason)
        {
            return Err(Error::Invalid(
                "invalid scheduled message cancellation audit",
            ));
        }
        let target = match change {
            ScheduleChange::Cancel { .. } => None,
            ScheduleChange::Reschedule(due) => Some(due),
        };
        let selected = self
            .select_bookings(tenant, query, group_id, Some(limit), target)
            .await?;
        let (ids, times): (Vec<_>, Vec<_>) = selected
            .page
            .items
            .iter()
            .map(|row| (row.message.id, row.message.due))
            .unzip();
        let mut outcome = ScheduleChangeResult {
            too_late: selected.too_late,
            remaining: selected.page.total_count - ids.len() as u64,
            ..ScheduleChangeResult::default()
        };
        if ids.is_empty() {
            return Ok(outcome);
        }
        let mut tx = self.begin_scheduled_mutation().await?;
        let locked: Vec<uuid::Uuid> = sqlx::query_scalar(
            "SELECT j.id FROM raddle_jobs j
             JOIN unnest($2::uuid[], $3::timestamptz[]) AS picked(id,due)
               ON j.id=picked.id AND j.available_at=picked.due
             WHERE j.tenant=$1 AND j.scheduled_contract IS NOT NULL AND j.status='ready'
               AND j.generation=0 AND j.attempts=0 AND j.owner IS NULL AND j.lease_until IS NULL
             ORDER BY j.available_at,j.sequence FOR UPDATE OF j SKIP LOCKED",
        )
        .bind(tenant)
        .bind(&ids)
        .bind(&times)
        .fetch_all(&mut *tx)
        .await?;
        let changed = match change {
            ScheduleChange::Cancel { actor, reason } => {
                sqlx::query(
                    "WITH canceled AS (
                     UPDATE raddle_jobs SET status='discarded'
                     WHERE id=ANY($1) AND available_at>clock_timestamp() RETURNING id
                 )
                 INSERT INTO raddle_discard_audit(job_id,actor,reason,discarded_at)
                 SELECT id,$2,$3,clock_timestamp() FROM canceled",
                )
                .bind(&locked)
                .bind(actor)
                .bind(reason)
                .execute(&mut *tx)
                .await?
            }
            ScheduleChange::Reschedule(due) => {
                sqlx::query(
                    "UPDATE raddle_jobs SET available_at=$2 WHERE id=ANY($1)
                 AND available_at>clock_timestamp() AND $2>clock_timestamp()
                 AND (expires_at IS NULL OR $2<expires_at)",
                )
                .bind(&locked)
                .bind(due)
                .execute(&mut *tx)
                .await?
            }
        };
        tx.commit().await?;
        outcome.changed = changed.rows_affected();
        outcome.unavailable = ids.len() as u64 - outcome.changed;
        Ok(outcome)
    }
}
