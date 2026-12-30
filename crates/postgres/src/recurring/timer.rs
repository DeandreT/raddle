use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use raddle::wire::Envelope;
use sqlx::Row;
use uuid::Uuid;

use super::{CronSchedule, OccurrenceEnvelope, ScheduleKey, control, cron, occurrence_id};
use crate::{
    Error, Scope, Store,
    cluster::{Cluster, ClusterError, Lease},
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
        let mut scope = fenced_scope(self, cluster, lease).await?;
        let row = sqlx::query(
            "SELECT incarnation,cron_expression,cron_timezone,cancelled,preschedule,next_due,
                    pending_jobs,pending_needs_repair,timer_namespace,timer_agent,timer_after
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
            if due <= now
                && (row.try_get::<bool, _>("pending_needs_repair")?
                    || untouched.len() != jobs.len())
            {
                // The old scheduler owes a specific materialized firing, not
                // general outage backfill. Let it repair under its normal rules.
                return Err(Error::Invalid(
                    "repair due recurring booking before timer adoption",
                ));
            }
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

    /// Waits for a tick using PostgreSQL time. An early wake releases the
    /// entire transaction before waiting, then rechecks the same grid instant.
    /// Commit the effects with the returned scope. A paused or already consumed
    /// tick yields `None`; a lost lease or superseded definition stops the timer.
    pub async fn begin_occurrence(
        &self,
        due: DateTime<Utc>,
    ) -> Result<Option<(Envelope, Scope<'static>)>, Error> {
        Ok(self
            .begin_occurrence_with_clock(due)
            .await?
            .map(|(envelope, scope, _)| (envelope, scope)))
    }

    /// Like [`Self::begin_occurrence`], also returning the PostgreSQL clock
    /// sampled by the admission update. The scope still owns the same fence.
    pub async fn begin_occurrence_with_clock(
        &self,
        due: DateTime<Utc>,
    ) -> Result<Option<(Envelope, Scope<'static>, DateTime<Utc>)>, Error> {
        if due < self.first || self.cron.next_after(due - TimeDelta::seconds(1))? != Some(due) {
            return Err(Error::Invalid("invalid leased cron occurrence"));
        }
        loop {
            let mut scope = fenced_scope(&self.store, &self.cluster, &self.lease).await?;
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
            if due > now {
                let delay = (due - now)
                    .to_std()
                    .map_err(|_| Error::Invalid("invalid timer delay"))?;
                scope.rollback().await?;
                tokio::time::sleep(delay).await;
                continue;
            }
            if row
                .try_get::<Option<DateTime<Utc>>, _>("paused_at")?
                .is_some()
                || due <= row.try_get::<DateTime<Utc>, _>("timer_after")?
            {
                scope.rollback().await?;
                return Ok(None);
            }
            let envelope = OccurrenceEnvelope::from_bytes(row.try_get("envelope")?)?
                .materialize(due, occurrence_id(self.incarnation, due))?;
            let admitted = sqlx::query_scalar(
            "UPDATE raddle_recurring SET timer_after=$4 WHERE tenant=$1 AND source=$2 AND name=$3
             RETURNING clock_timestamp()",
        )
        .bind(self.key.tenant())
        .bind(self.key.source())
        .bind(self.key.name())
        .bind(due)
        .fetch_one(scope.connection())
        .await?;
            return Ok(Some((envelope, scope, admitted)));
        }
    }

    /// Computes the next future tick after a completed or skipped occurrence
    /// on the database clock, without accumulating handler latency.
    pub async fn next_after_tick(
        &self,
        due: DateTime<Utc>,
    ) -> Result<Option<DateTime<Utc>>, Error> {
        let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(&self.store.pool)
            .await?;
        self.cron.next_after(now.max(due))
    }
}

// Only retry a refused NOWAIT fence, before touching the schedule or invoking
// the callback. Each retry starts a fresh transaction and validates the lease.
async fn fenced_scope(
    store: &Store,
    cluster: &Cluster,
    lease: &Lease,
) -> Result<Scope<'static>, Error> {
    let mut backoff = Duration::from_millis(10);
    loop {
        let mut scope = store.begin().await?;
        match scope.enforce_agent(cluster, lease).await {
            Ok(()) => return Ok(scope),
            Err(ClusterError::Database(error))
                if backoff < Duration::from_secs(2)
                    && error
                        .as_database_error()
                        .is_some_and(|err| err.code().as_deref() == Some("55P03")) =>
            {
                scope.rollback().await?;
                tokio::time::sleep(backoff).await;
                backoff *= 2;
            }
            Err(error) => return Err(error.into()),
        }
    }
}
