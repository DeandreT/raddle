use std::collections::HashSet;

use chrono::{DateTime, Utc};
use sqlx::{QueryBuilder, Sqlite};
use uuid::Uuid;

use super::Schedule;
use crate::Error;

/// Exact intersecting filters within an authorized schedule binding.
#[derive(Default)]
pub struct ScheduleFilter<'a> {
    /// Exact booking group, independent of routing.
    pub group_id: Option<&'a str>,
    /// Exact wire contract.
    pub contract: Option<&'a str>,
    /// Original saga header.
    pub saga_id: Option<&'a str>,
    /// Envelope IDs, distinct from delivery IDs. Empty means any; maximum 100.
    pub message_ids: &'a [Uuid],
    /// Inclusive lower due time at SQLite millisecond precision.
    pub from: Option<DateTime<Utc>>,
    /// Inclusive upper due time at SQLite millisecond precision.
    pub through: Option<DateTime<Utc>>,
}

impl ScheduleFilter<'_> {
    pub(super) fn validate(&self) -> Result<(), Error> {
        if self.message_ids.len() > 100
            || self.message_ids.iter().any(Uuid::is_nil)
            || self.from.zip(self.through).is_some_and(|(a, b)| a > b)
            || self.group_id.is_some_and(|id| id.contains('\0'))
            || self
                .contract
                .is_some_and(|s| raddle::SubscriptionName::try_new(s).is_err())
            || self.saga_id.is_some_and(|s| s.is_empty() || s.len() > 2048)
        {
            return Err(Error::Invalid("invalid schedule filter"));
        }
        Ok(())
    }

    pub(super) fn apply<'q>(&'q self, sql: &mut QueryBuilder<'q, Sqlite>) {
        if let Some(group) = self.group_id {
            sql.push(" AND scheduled_group=").push_bind(group);
        }
        if let Some(contract) = self.contract {
            sql.push(" AND scheduled_contract=").push_bind(contract);
        }
        if let Some(saga) = self.saga_id {
            sql.push(" AND scheduled_saga=").push_bind(saga);
        }
        if let Some(from) = self.from {
            sql.push(" AND available_at>=")
                .push_bind(from.timestamp_millis());
        }
        if let Some(through) = self.through {
            sql.push(" AND available_at<=")
                .push_bind(through.timestamp_millis());
        }
        if !self.message_ids.is_empty() {
            sql.push(" AND message_id IN (");
            let mut ids = sql.separated(",");
            for id in self.message_ids {
                ids.push_bind(id.to_string());
            }
            ids.push_unseparated(")");
        }
    }
}

/// Operation on future, unclaimed explicit bookings.
pub enum ScheduleChange {
    /// Remove the booking and free its producer key, like `Schedule::cancel`.
    Cancel,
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
    /// Selected rows no longer future or outside the requested target's validity.
    pub unavailable: u64,
    /// Future matches beyond the limit, excluding bookings already at the target.
    pub remaining: u64,
}

impl Schedule<'_> {
    /// Changes at most 100 future bookings in due-time/insertion order.
    /// Requires an explicit filter and independent authorization for the operation.
    /// Selection and change hold the same writer transaction. Busy errors propagate.
    /// A future booking already at the requested millisecond counts as found
    /// but consumes no slot and contributes to none of the counters.
    pub async fn change_matching(
        &self,
        filter: &ScheduleFilter<'_>,
        change: ScheduleChange,
        limit: u32,
    ) -> Result<ScheduleChangeResult, Error> {
        filter.validate()?;
        if !(1..=100).contains(&limit)
            || (filter.group_id.is_none()
                && filter.contract.is_none()
                && filter.saga_id.is_none()
                && filter.from.is_none()
                && filter.through.is_none()
                && filter.message_ids.is_empty())
        {
            return Err(Error::Invalid("invalid scheduled change selection"));
        }
        let mut tx = self.store.pool.begin_with("BEGIN IMMEDIATE").await?;
        let now = Utc::now().timestamp_millis();
        let candidates = |sql: &mut QueryBuilder<'_, Sqlite>| {
            sql.push("available_at>").push_bind(now);
            if let ScheduleChange::Reschedule(time) = change {
                sql.push(" AND available_at<>")
                    .push_bind(time.timestamp_millis());
            }
        };
        // Named IDs must still match rows that need no change.
        let mut counts = QueryBuilder::new("SELECT count(*) FILTER (WHERE ");
        candidates(&mut counts);
        counts.push("),count(*) FILTER (WHERE available_at<=");
        counts.push_bind(now).push("),");
        if filter.message_ids.is_empty() {
            counts.push("0");
        } else {
            counts.push("count(DISTINCT message_id)");
        }
        counts.push(" FROM raddle_jobs");
        self.restrict(&mut counts, None);
        filter.apply(&mut counts);
        let (waiting, due, found): (i64, i64, i64) =
            counts.build_query_as().fetch_one(&mut *tx).await?;
        let named = filter.message_ids.iter().collect::<HashSet<_>>().len() as i64;
        let selected = waiting.min(i64::from(limit));
        let mut sql = match change {
            ScheduleChange::Cancel => QueryBuilder::new("DELETE FROM raddle_jobs"),
            ScheduleChange::Reschedule(time) => {
                let mut update = QueryBuilder::new("UPDATE raddle_jobs SET available_at=");
                update.push_bind(time.timestamp_millis());
                update
            }
        };
        sql.push(" WHERE id IN (SELECT id FROM raddle_jobs");
        self.restrict(&mut sql, None);
        filter.apply(&mut sql);
        sql.push(" AND ");
        candidates(&mut sql);
        sql.push(" ORDER BY available_at,sequence LIMIT ")
            .push_bind(selected)
            .push(")");
        let cutoff = Utc::now().timestamp_millis();
        sql.push(" AND available_at>").push_bind(cutoff);
        if let ScheduleChange::Reschedule(time) = change {
            let target = time.timestamp_millis();
            sql.push(" AND ")
                .push_bind(target)
                .push(">")
                .push_bind(cutoff)
                .push(" AND (expires_at IS NULL OR expires_at>")
                .push_bind(target)
                .push(")");
        }
        let changed = sql.build().execute(&mut *tx).await?.rows_affected();
        tx.commit().await?;
        Ok(ScheduleChangeResult {
            changed,
            too_late: (due + named - found) as u64,
            unavailable: selected as u64 - changed,
            remaining: (waiting - selected) as u64,
        })
    }
}
