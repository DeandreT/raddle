use chrono::{DateTime, Utc};
use sqlx::{Row, postgres::PgRow};
use uuid::Uuid;

use super::{Cadence, CronExecutionPath, EXHAUSTED_CRON, RecurringOperation, ScheduleKey};
use crate::{Error, Scope, Store};

/// Database state for one tenant's configured schedule; contains no payload.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct ScheduleState {
    /// Stored cadence cursor. None while paused, cancelled or exhausted.
    /// An exhausted schedule still accepts manual triggers.
    pub next_due: Option<DateTime<Utc>>,
    /// First successful pause time, preserved on double pause.
    pub paused_at: Option<DateTime<Utc>>,
    /// A coalesced request that has not yet entered message custody.
    pub trigger_requested_at: Option<DateTime<Utc>>,
    /// The tracked canonical job IDs for the pre-scheduled occurrence.
    pub pending_jobs: Vec<Uuid>,
    /// A cancelled definition must be explicitly replaced to schedule work.
    pub cancelled: bool,
    /// The selected delivery path, independent of pause and cancellation.
    pub execution_path: CronExecutionPath,
    /// Configured timer agent, independent of its current lease holder.
    pub timer_agent: Option<String>,
}

impl Store {
    /// Read one recurring schedule's persisted state. None means unknown.
    pub async fn recurring_state(&self, key: &ScheduleKey) -> Result<Option<ScheduleState>, Error> {
        let row = sqlx::query(
            "SELECT next_due,paused_at,trigger_requested_at,pending_jobs,cancelled, \
                    timer_after,timer_agent,interval_us,cron_expression,cron_timezone,clock_timestamp() AS observed \
             FROM raddle_recurring WHERE tenant=$1 AND source=$2 AND name=$3",
        )
        .bind(&key.tenant)
        .bind(&key.source)
        .bind(&key.name)
        .fetch_optional(&self.pool)
        .await?;
        row.map(|row| {
            let paused_at: Option<DateTime<Utc>> = row.try_get("paused_at")?;
            let cancelled: bool = row.try_get("cancelled")?;
            let timer_after: Option<DateTime<Utc>> = row.try_get("timer_after")?;
            Ok(ScheduleState {
                next_due: if cancelled || paused_at.is_some() {
                    None
                } else if let Some(after) = timer_after {
                    let observed: DateTime<Utc> = row.try_get("observed")?;
                    Cadence::from_row(&row)?.next_after(after, observed.max(after))?
                } else {
                    let due = row.try_get("next_due")?;
                    let cron = row.try_get::<Option<&str>, _>("cron_expression")?.is_some();
                    (!cron || due != EXHAUSTED_CRON).then_some(due)
                },
                execution_path: if timer_after.is_some() {
                    CronExecutionPath::Timer
                } else {
                    CronExecutionPath::ScheduledMessages
                },
                timer_agent: row.try_get("timer_agent")?,
                paused_at,
                trigger_requested_at: row.try_get("trigger_requested_at")?,
                pending_jobs: row.try_get("pending_jobs")?,
                cancelled,
            })
        })
        .transpose()
    }
}

impl Scope<'_> {
    /// Pauses a known schedule and cancels its not-yet-claimed tracked jobs in
    /// the same transaction. Executing/retrying jobs are unaffected. An
    /// outstanding manual request waits for a resume.
    pub async fn pause_recurring(&mut self, key: &ScheduleKey) -> Result<bool, Error> {
        let operation = RecurringOperation::new(self);
        let result = async {
            let schedule = lock(operation.scope, key).await?;
            if schedule.try_get::<Option<DateTime<Utc>>, _>("paused_at")?.is_some()
                || schedule.try_get::<bool, _>("cancelled")?
            {
                return Ok(false);
            }
            let ids: Vec<Uuid> = schedule.try_get("pending_jobs")?;
            cancel_pending(operation.scope, &ids).await?;
            sqlx::query(
                "UPDATE raddle_recurring SET paused_at=clock_timestamp(),pending_jobs='{}',pending_needs_repair=false,pending_work_at=NULL \
                 WHERE tenant=$1 AND source=$2 AND name=$3",
            ).bind(&key.tenant).bind(&key.source).bind(&key.name)
                .execute(operation.scope.connection()).await?;
            Ok(true)
        }.await;
        operation.finish(result)
    }

    /// Resumes a paused schedule at the next cadence instant strictly after
    /// the database clock. The elapsed pause window is never backfilled.
    pub async fn resume_recurring(&mut self, key: &ScheduleKey) -> Result<bool, Error> {
        self.resume_recurring_inner(key, None).await
    }

    /// Resumes at an explicit authoritative time, like `RecurringScheduler::run_at`.
    pub async fn resume_recurring_at(
        &mut self,
        key: &ScheduleKey,
        now: DateTime<Utc>,
    ) -> Result<bool, Error> {
        self.resume_recurring_inner(key, Some(now)).await
    }

    async fn resume_recurring_inner(
        &mut self,
        key: &ScheduleKey,
        now: Option<DateTime<Utc>>,
    ) -> Result<bool, Error> {
        let operation = RecurringOperation::new(self);
        let result = async {
            let schedule = lock(operation.scope, key).await?;
            if schedule.try_get::<Option<DateTime<Utc>>, _>("paused_at")?.is_none()
                || schedule.try_get::<bool, _>("cancelled")?
            {
                return Ok(false);
            }
            let now = match now {
                Some(now) => now,
                None => sqlx::query_scalar("SELECT clock_timestamp()")
                    .fetch_one(operation.scope.connection()).await?,
            };
            let due = Cadence::from_row(&schedule)?.next_after(schedule.try_get("next_due")?, now)?;
            sqlx::query(
                "UPDATE raddle_recurring SET paused_at=NULL,next_due=$4,retry_after=NULL,last_error=NULL, \
                     timer_after=CASE WHEN timer_after IS NOT NULL THEN GREATEST(timer_after,$5) END, \
                     preschedule=preschedule AND $6, \
                     pending_work_at=CASE WHEN preschedule AND $6 THEN $5 END \
                 WHERE tenant=$1 AND source=$2 AND name=$3",
            ).bind(&key.tenant).bind(&key.source).bind(&key.name)
                .bind(due.unwrap_or(EXHAUSTED_CRON)).bind(now).bind(due.is_some())
                .execute(operation.scope.connection()).await?;
            Ok(true)
        }.await;
        operation.finish(result)
    }

    /// Records one additional firing without modifying cadence or pending
    /// scheduled jobs. Returns false if a manual request is already outstanding.
    pub async fn trigger_recurring(&mut self, key: &ScheduleKey) -> Result<bool, Error> {
        let operation = RecurringOperation::new(self);
        let result = async {
            let schedule = lock(operation.scope, key).await?;
            if schedule.try_get::<bool, _>("cancelled")? {
                return Err(Error::ScheduleCancelled);
            }
            if schedule
                .try_get::<Option<DateTime<Utc>>, _>("paused_at")?
                .is_some()
            {
                return Err(Error::SchedulePaused);
            }
            let updated = sqlx::query(
                "UPDATE raddle_recurring SET trigger_requested_at=clock_timestamp(),trigger_id=$4 \
                 WHERE tenant=$1 AND source=$2 AND name=$3 AND trigger_requested_at IS NULL",
            )
            .bind(&key.tenant)
            .bind(&key.source)
            .bind(&key.name)
            .bind(Uuid::new_v4())
            .execute(operation.scope.connection())
            .await?;
            Ok(updated.rows_affected() == 1)
        }
        .await;
        operation.finish(result)
    }

    /// Cancels the pending, never-started jobs for one known schedule. While
    /// active, its poller detects the missing jobs and repairs the occurrence
    /// using the original logical identity. Does not affect executing jobs.
    pub async fn cancel_pending_recurring_occurrence(
        &mut self,
        key: &ScheduleKey,
    ) -> Result<u64, Error> {
        let operation = RecurringOperation::new(self);
        let result = async {
            let schedule = lock(operation.scope, key).await?;
            let ids: Vec<Uuid> = schedule.try_get("pending_jobs")?;
            let removed = cancel_pending(operation.scope, &ids).await?;
            if removed > 0 {
                sqlx::query(
                    "UPDATE raddle_recurring SET pending_needs_repair=true, \
                         pending_work_at=COALESCE(pending_work_at,clock_timestamp()) \
                     WHERE tenant=$1 AND source=$2 AND name=$3",
                )
                .bind(&key.tenant)
                .bind(&key.source)
                .bind(&key.name)
                .execute(operation.scope.connection())
                .await?;
            }
            Ok(removed)
        }
        .await;
        operation.finish(result)
    }
}

async fn lock(scope: &mut Scope<'_>, key: &ScheduleKey) -> Result<PgRow, Error> {
    lock_optional(scope, key)
        .await?
        .ok_or(Error::UnknownSchedule)
}

pub(super) async fn lock_optional(
    scope: &mut Scope<'_>,
    key: &ScheduleKey,
) -> Result<Option<PgRow>, Error> {
    sqlx::query(
        "SELECT next_due,interval_us,cron_expression,cron_timezone,paused_at,cancelled,pending_jobs \
         FROM raddle_recurring WHERE tenant=$1 AND source=$2 AND name=$3 FOR UPDATE",
    )
    .bind(&key.tenant)
    .bind(&key.source)
    .bind(&key.name)
    .fetch_optional(scope.connection())
    .await
    .map_err(Error::from)
}

pub(super) async fn cancel_pending(scope: &mut Scope<'_>, ids: &[Uuid]) -> Result<u64, Error> {
    if ids.is_empty() {
        return Ok(0);
    }
    let removed =
        sqlx::query("DELETE FROM raddle_jobs WHERE id=ANY($1) AND status='ready' AND attempts=0")
            .bind(ids)
            .execute(scope.connection())
            .await?;
    Ok(removed.rows_affected())
}
