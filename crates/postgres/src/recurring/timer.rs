use chrono::{DateTime, TimeDelta, Utc};
use raddle::wire::Envelope;
use sqlx::Row;
use uuid::Uuid;

use super::{CronSchedule, OccurrenceEnvelope, ScheduleKey, control, cron, occurrence_id};
use crate::{
    Error, Scope, Store,
    cluster::{Cluster, Lease},
};

/// A leased timer bound to one registered cron incarnation. Ownership and
/// pause state are checked again in each occurrence's transaction.
pub struct RecurringTimer {
    store: Store,
    cluster: Cluster,
    lease: Lease,
    key: ScheduleKey,
    incarnation: Uuid,
    cron: CronSchedule,
    first: DateTime<Utc>,
}

impl Store {
    /// Moves a prescheduled cron to a named application agent or resumes it
    /// with that same agent's new lease. The definition, incarnation, pause
    /// state and outstanding manual request survive the transition.
    ///
    /// Assign a dedicated agent to each key. A different agent or namespace
    /// cannot take over the binding. Explicit replacement starts a new incarnation.
    pub async fn adopt_recurring_timer(
        &self,
        key: &ScheduleKey,
        cluster: &Cluster,
        lease: &Lease,
    ) -> Result<RecurringTimer, Error> {
        if !cluster.shares_store_pool(self) || !cluster.has_application_agent(lease.agent()) {
            return Err(Error::Invalid(
                "cron timer requires a local application agent",
            ));
        }
        let mut scope = self.begin().await?;
        scope.enforce_agent(cluster, lease).await?;
        let row = sqlx::query(
            "SELECT incarnation,cron_expression,cron_timezone,cancelled,preschedule,next_due,
                    pending_jobs,timer_namespace,timer_agent,timer_after
             FROM raddle_recurring WHERE tenant=$1 AND source=$2 AND name=$3 FOR UPDATE",
        )
        .bind(key.tenant())
        .bind(key.source())
        .bind(key.name())
        .fetch_optional(scope.connection())
        .await?
        .ok_or(Error::UnknownSchedule)?;
        if row.try_get::<bool, _>("cancelled")? {
            return Err(Error::ScheduleCancelled);
        }
        let expression = row
            .try_get::<Option<&str>, _>("cron_expression")?
            .ok_or(Error::Invalid("timer requires a registered cron"))?;
        let cron = CronSchedule::new(expression, Some(row.try_get("cron_timezone")?))?;
        let timer_after: Option<DateTime<Utc>> = row.try_get("timer_after")?;
        let (after, now) = if let Some(after) = timer_after {
            if row.try_get::<&str, _>("timer_namespace")? != lease.namespace()
                || row.try_get::<&str, _>("timer_agent")? != lease.agent()
            {
                return Err(Error::IdentityConflict);
            }
            let now = sqlx::query_scalar("SELECT clock_timestamp()")
                .fetch_one(scope.connection())
                .await?;
            (after, now)
        } else {
            if !row.try_get::<bool, _>("preschedule")? {
                return Err(Error::Invalid("timer requires a prescheduled cron"));
            }
            let due: DateTime<Utc> = row.try_get("next_due")?;
            let jobs: Vec<Uuid> = row.try_get("pending_jobs")?;
            // Lock the bounded fan-out before checking the clock. Once a
            // worker has started any route, leave that firing in ordinary
            // custody in its entirety, including retries and audited replays.
            let untouched: Vec<bool> = sqlx::query_scalar(
                "SELECT status='ready' AND attempts=0 AND generation=0
                 FROM raddle_jobs WHERE id=ANY($1) FOR UPDATE",
            )
            .bind(&jobs)
            .fetch_all(scope.connection())
            .await?;
            let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
                .fetch_one(scope.connection())
                .await?;
            let after = if due > now && untouched.iter().all(|ready| *ready) {
                control::cancel_pending(&mut scope, &jobs).await?;
                due - TimeDelta::seconds(1)
            } else {
                now.max(due)
            };
            sqlx::query(
                "UPDATE raddle_recurring SET timer_namespace=$4,timer_agent=$5,timer_after=$6,
                    preschedule=false,next_due='262142-12-31 23:59:59.999999+00',
                    pending_jobs='{}',pending_needs_repair=false,pending_work_at=NULL,
                    retry_after=NULL,last_error=NULL
                 WHERE tenant=$1 AND source=$2 AND name=$3",
            )
            .bind(key.tenant())
            .bind(key.source())
            .bind(key.name())
            .bind(lease.namespace())
            .bind(lease.agent())
            .bind(after)
            .execute(scope.connection())
            .await?;
            (after, now)
        };
        let first = cron::require_next(&cron, after.max(now))?;
        let incarnation = row.try_get("incarnation")?;
        scope.commit(now).await?;
        Ok(RecurringTimer {
            store: self.clone(),
            cluster: cluster.clone(),
            lease: lease.clone(),
            key: key.clone(),
            incarnation,
            cron,
            first,
        })
    }
}

impl RecurringTimer {
    /// First eligible grid instant after adoption or failover.
    pub fn first_due(&self) -> DateTime<Utc> {
        self.first
    }

    /// The persisted schedule, including the registered time zone.
    pub fn schedule(&self) -> &CronSchedule {
        &self.cron
    }

    /// Returns the canonical envelope and a fenced transaction for this tick.
    /// Commit the effects with this scope. A paused, early or already consumed
    /// tick yields `None`; a lost lease or superseded definition stops the timer.
    pub async fn begin_occurrence(
        &self,
        due: DateTime<Utc>,
    ) -> Result<Option<(Envelope, Scope<'static>)>, Error> {
        if due < self.first || self.cron.next_after(due - TimeDelta::seconds(1))? != Some(due) {
            return Err(Error::Invalid("invalid leased cron occurrence"));
        }
        let mut scope = self.store.begin().await?;
        scope.enforce_agent(&self.cluster, &self.lease).await?;
        let row = sqlx::query(
            "SELECT envelope,paused_at,timer_after FROM raddle_recurring
             WHERE tenant=$1 AND source=$2 AND name=$3 AND incarnation=$4 AND NOT cancelled
               AND timer_namespace=$5 AND timer_agent=$6 FOR UPDATE",
        )
        .bind(self.key.tenant())
        .bind(self.key.source())
        .bind(self.key.name())
        .bind(self.incarnation)
        .bind(self.lease.namespace())
        .bind(self.lease.agent())
        .fetch_optional(scope.connection())
        .await?
        .ok_or(Error::ScheduleCancelled)?;
        let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(scope.connection())
            .await?;
        if row
            .try_get::<Option<DateTime<Utc>>, _>("paused_at")?
            .is_some()
            || due <= row.try_get::<DateTime<Utc>, _>("timer_after")?
            || due > now
        {
            scope.rollback().await?;
            return Ok(None);
        }
        let envelope = OccurrenceEnvelope::from_bytes(row.try_get("envelope")?)?
            .materialize(due, occurrence_id(self.incarnation, due))?;
        sqlx::query(
            "UPDATE raddle_recurring SET timer_after=$4 WHERE tenant=$1 AND source=$2 AND name=$3",
        )
        .bind(self.key.tenant())
        .bind(self.key.source())
        .bind(self.key.name())
        .bind(due)
        .execute(scope.connection())
        .await?;
        Ok(Some((envelope, scope)))
    }
}
