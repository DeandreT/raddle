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
    /// First schedule-row pause time, independent of agent restrictions.
    pub paused_at: Option<DateTime<Utc>>,
    /// Whether the schedule row or its bound timer agent is paused.
    pub paused: bool,
    /// Whether the bound timer agent has a persisted pause restriction.
    pub agent_paused: bool,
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
    /// Cluster namespace of the configured agent.
    pub timer_namespace: Option<String>,
    /// Observed assignment instance with a live lease and membership.
    /// This snapshot neither authorizes work nor proves a callback is running.
    pub timer_owner: Option<Uuid>,
}

impl Store {
    /// Read one recurring schedule's persisted state. None means unknown.
    pub async fn recurring_state(&self, key: &ScheduleKey) -> Result<Option<ScheduleState>, Error> {
        let row = sqlx::query(
            "SELECT r.next_due,r.paused_at,r.trigger_requested_at,r.pending_jobs,r.cancelled,
                    r.timer_after,r.timer_agent,r.timer_namespace,r.interval_us,r.cron_expression,
                    r.cron_timezone,clock_timestamp() AS observed,COALESCE(a.paused,h.paused,false) AS agent_paused,
                    CASE WHEN NOT a.paused AND a.lease_until>clock_timestamp()
                         AND m.expires_at>clock_timestamp() THEN a.owner END AS timer_owner
             FROM raddle_recurring r
             LEFT JOIN raddle_cluster_agents a ON a.namespace=r.timer_namespace AND a.name=r.timer_agent
             LEFT JOIN raddle_cluster_agent_authority h ON h.namespace=r.timer_namespace AND h.name=r.timer_agent
             LEFT JOIN raddle_cluster_members m ON m.namespace=a.namespace AND m.instance=a.owner
             WHERE r.tenant=$1 AND r.source=$2 AND r.name=$3",
        )
        .bind(&key.tenant)
        .bind(&key.source)
        .bind(&key.name)
        .fetch_optional(&self.pool)
        .await?;
        row.map(|row| {
            let paused_at: Option<DateTime<Utc>> = row.try_get("paused_at")?;
            let agent_paused: bool = row.try_get("agent_paused")?;
            let paused = paused_at.is_some() || agent_paused;
            let cancelled: bool = row.try_get("cancelled")?;
            let timer_after: Option<DateTime<Utc>> = row.try_get("timer_after")?;
            Ok(ScheduleState {
                next_due: if cancelled || paused {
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
                timer_namespace: row.try_get("timer_namespace")?,
                timer_owner: row.try_get("timer_owner")?,
                agent_paused,
                paused,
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
    /// A paused schedule or bound agent refuses the request. A conflicting
    /// assignment write returns PostgreSQL lock contention (`55P03`).
    pub async fn trigger_recurring(&mut self, key: &ScheduleKey) -> Result<bool, Error> {
        let operation = RecurringOperation::new(self);
        let result = async {
            lock_manual(operation.scope, key).await?;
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

pub(super) async fn lock_manual(scope: &mut Scope<'_>, key: &ScheduleKey) -> Result<PgRow, Error> {
    // r.* also supports queued requests before the timer-binding migration.
    // Do not cache this result shape across an in-place upgrade.
    let row = sqlx::query(
        "SELECT r.*,clock_timestamp() AS requested FROM raddle_recurring r
         WHERE tenant=$1 AND source=$2 AND name=$3 FOR UPDATE",
    )
    .persistent(false)
    .bind(key.tenant())
    .bind(key.source())
    .bind(key.name())
    .fetch_optional(scope.connection())
    .await?
    .ok_or(Error::UnknownSchedule)?;
    if row.try_get::<bool, _>("cancelled")? {
        return Err(Error::ScheduleCancelled);
    }
    if row
        .try_get::<Option<DateTime<Utc>>, _>("paused_at")?
        .is_some()
        || !manual_allowed(scope, &row, false).await?
    {
        return Err(Error::SchedulePaused);
    }
    Ok(row)
}

// Read the binding from the locked schedule, then serialize with pause through
// commit. Never wait for the agent in reverse fence order. A poll can defer a
// busy row; an explicit request gets the database's retryable lock error.
pub(super) async fn manual_allowed(
    scope: &mut Scope<'_>,
    row: &PgRow,
    polling: bool,
) -> Result<bool, Error> {
    let namespace = match row.try_get::<Option<&str>, _>("timer_namespace") {
        Ok(Some(namespace)) => namespace,
        Ok(None) | Err(sqlx::Error::ColumnNotFound(_)) => return Ok(true),
        Err(error) => return Err(error.into()),
    };
    let query = if polling {
        "SELECT NOT paused FROM raddle_cluster_agents WHERE namespace=$1 AND name=$2 FOR SHARE SKIP LOCKED"
    } else {
        "SELECT NOT paused FROM raddle_cluster_agents WHERE namespace=$1 AND name=$2 FOR SHARE NOWAIT"
    };
    let allowed = sqlx::query_scalar(query)
        .bind(namespace)
        .bind(row.try_get::<&str, _>("timer_agent")?)
        .fetch_optional(scope.connection())
        .await?;
    Ok(allowed.unwrap_or(false))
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
