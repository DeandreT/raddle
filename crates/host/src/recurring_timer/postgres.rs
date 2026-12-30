use std::{
    ops::ControlFlow,
    sync::{Arc, OnceLock},
    time::Duration,
};

use chrono::{DateTime, Utc};
use raddle::wire::Envelope;
use raddle_postgres::{
    CronSchedule, Error, HandlerFuture, RecurringTimer, ScheduleKey, Scope, Store,
    cluster::{Cluster, ClusterError, Lease, Node},
};
use tokio::{sync::watch, time::Instant};
use tracing::Instrument;

use crate::{Host, HostError, PostgresAgentStart, ServiceContext, ServiceFailure};

type Skips = OnceLock<watch::Sender<u64>>;

impl Host {
    /// Enrolls a cron timer for the ordinary START route of a named Balanced
    /// PostgreSQL agent. The application owns placement and lease renewal.
    /// Supply a store using the coordinator's pool; the callback and its
    /// effects run in the same transaction as the exact assignment fence.
    ///
    /// A rejected callback rolls back. A revoked assignment stops the agent;
    /// a new owner starts at its next future occurrence. Overlapping ticks
    /// are skipped. External actions are outside the SQL fence.
    pub fn postgres_startable_cron_timer<F>(
        &mut self,
        cluster: Cluster,
        member: Node,
        agent: &str,
        schedule: CronSchedule,
        store: Store,
        invoke: F,
    ) -> Result<PostgresAgentStart, HostError>
    where
        F: for<'a> Fn(DateTime<Utc>, &'a mut Scope<'static>) -> HandlerFuture<'a>
            + Send
            + Sync
            + 'static,
    {
        if !cluster.shares_store_pool(&store) {
            return Err(HostError::Invalid(
                "cron timer requires its coordinator's store pool",
            ));
        }
        let schedule = Arc::new(schedule);
        let invoke = Arc::new(invoke);
        let skips = Arc::new(Skips::new());
        let observer = Arc::downgrade(&skips);
        let mut start = self.postgres_startable_agent(
            cluster.clone(),
            member,
            agent,
            move |context, lease| {
                let skips = skips.clone();
                let (schedule, cluster, store, invoke) = (
                    schedule.clone(),
                    cluster.clone(),
                    store.clone(),
                    invoke.clone(),
                );
                async move {
                    run_timer(
                        context, &schedule, &cluster, &lease, &store, &*invoke, &skips,
                    )
                    .await
                }
            },
        )?;
        start.timer_skips = Some(observer);
        Ok(start)
    }

    /// Registers a Balanced START route that adopts a persisted prescheduled
    /// cron under its assignment fence before becoming ready. Use a dedicated
    /// agent for this key. The application owns placement and lease renewal.
    ///
    /// The callback receives the canonical occurrence envelope and an SQL
    /// scope. Its effects and the timer cursor commit together on success.
    /// A rejection rolls back; the timer continues at the next future tick.
    /// External effects are outside this fence. Manual requests remain on
    /// their registered routes, independent of this callback.
    pub fn postgres_startable_recurring_timer<F>(
        &mut self,
        cluster: Cluster,
        member: Node,
        agent: &str,
        key: ScheduleKey,
        store: Store,
        invoke: F,
    ) -> Result<PostgresAgentStart, HostError>
    where
        F: for<'a> Fn(Envelope, &'a mut Scope<'static>) -> HandlerFuture<'a>
            + Send
            + Sync
            + 'static,
    {
        if !cluster.shares_store_pool(&store) {
            return Err(HostError::Invalid(
                "cron timer requires its coordinator's store pool",
            ));
        }
        let invoke = Arc::new(invoke);
        let skips = Arc::new(Skips::new());
        let observer = Arc::downgrade(&skips);
        let mut start = self.postgres_startable_agent(
            cluster.clone(),
            member,
            agent,
            move |context, lease| {
                let skips = skips.clone();
                let (cluster, key, store, invoke) =
                    (cluster.clone(), key.clone(), store.clone(), invoke.clone());
                async move {
                    if *context.shutdown().borrow() {
                        return Ok(());
                    }
                    // Once adoption starts, observe its COMMIT result during Host drain.
                    let timer = match store.adopt_recurring_timer(&key, &cluster, &lease).await {
                        Ok(timer) => timer,
                        Err(
                            Error::Cluster(ClusterError::StaleLease) | Error::ScheduleCancelled,
                        ) => {
                            return Ok(());
                        }
                        Err(
                            Error::Database(_)
                            | Error::Cluster(ClusterError::Database(_) | ClusterError::Timeout),
                        ) => return Err(ServiceFailure::Transient),
                        Err(_) => return Err(ServiceFailure::Permanent),
                    };
                    run_registered(context, &timer, key.name(), &*invoke, &skips).await
                }
            },
        )?;
        start.timer_skips = Some(observer);
        Ok(start)
    }
}

async fn run_timer<F>(
    mut context: ServiceContext,
    schedule: &CronSchedule,
    cluster: &Cluster,
    lease: &Lease,
    store: &Store,
    invoke: &F,
    skips: &Skips,
) -> Result<(), ServiceFailure>
where
    F: for<'a> Fn(DateTime<Utc>, &'a mut Scope<'static>) -> HandlerFuture<'a>,
{
    let mut after = Utc::now();
    context.set_ready(true);
    while let Some(due) = schedule
        .next_after(after)
        .map_err(|_| ServiceFailure::Permanent)?
    {
        let delay = due
            .signed_duration_since(Utc::now())
            .to_std()
            .unwrap_or(Duration::ZERO);
        tokio::select! {
            biased;
            () = context.cancelled() => return Ok(()),
            () = tokio::time::sleep(delay) => {}
        }
        let occurrence = tracing::info_span!(
            parent: None,
            "raddle.recurring.occurrence",
            schedule.name = lease.agent(),
            schedule.occurrence = %due,
        );
        if run_occurrence(
            cluster,
            lease,
            store,
            due,
            invoke,
            &mut context,
            (schedule, skips),
        )
        .instrument(occurrence)
        .await?
        .is_break()
        {
            return Ok(());
        }
        after = Utc::now().max(due);
    }
    Ok(())
}

async fn run_registered<F>(
    mut context: ServiceContext,
    timer: &RecurringTimer,
    name: &str,
    invoke: &F,
    skips: &Skips,
) -> Result<(), ServiceFailure>
where
    F: for<'a> Fn(Envelope, &'a mut Scope<'static>) -> HandlerFuture<'a>,
{
    let mut next = Some(timer.first_due());
    context.set_ready(true);
    while let Some(due) = next {
        let admitted = tokio::select! {
            biased;
            () = context.cancelled() => return Ok(()),
            result = timer.begin_occurrence_with_clock(due) => result,
        };
        match admitted {
            Ok(Some((envelope, mut scope, admitted))) => {
                let span = tracing::info_span!(
                    parent: None, "raddle.recurring.occurrence",
                    schedule.name = name, schedule.occurrence = %due,
                );
                let outcome = observe(
                    (timer.schedule(), skips),
                    &mut context,
                    admitted.max(due),
                    invoke(envelope, &mut scope),
                )
                .instrument(span)
                .await;
                let result = if outcome.is_ok() {
                    scope.commit(Utc::now()).await
                } else {
                    scope.rollback().await
                };
                result.map_err(|_| ServiceFailure::Transient)?;
            }
            Ok(None) => {}
            Err(Error::Cluster(ClusterError::StaleLease) | Error::ScheduleCancelled) => {
                return Ok(());
            }
            Err(
                Error::Database(_)
                | Error::Cluster(ClusterError::Database(_) | ClusterError::Timeout),
            ) => return Err(ServiceFailure::Transient),
            Err(_) => return Err(ServiceFailure::Permanent),
        }
        next = tokio::select! {
            biased;
            () = context.cancelled() => return Ok(()),
            result = timer.next_after_tick(due) => result.map_err(|_| ServiceFailure::Transient)?,
        };
    }
    Ok(())
}

async fn run_occurrence<F>(
    cluster: &Cluster,
    lease: &Lease,
    store: &Store,
    due: DateTime<Utc>,
    invoke: &F,
    context: &mut ServiceContext,
    observation: (&CronSchedule, &Skips),
) -> Result<ControlFlow<()>, ServiceFailure>
where
    F: for<'a> Fn(DateTime<Utc>, &'a mut Scope<'static>) -> HandlerFuture<'a>,
{
    let mut scope = store.begin().await.map_err(|_| ServiceFailure::Transient)?;
    match scope.enforce_agent(cluster, lease).await {
        Ok(()) => {}
        Err(ClusterError::StaleLease) => return Ok(ControlFlow::Break(())),
        Err(ClusterError::Database(error))
            if error
                .as_database_error()
                .is_some_and(|error| error.code().as_deref() == Some("55P03")) =>
        {
            scope
                .rollback()
                .await
                .map_err(|_| ServiceFailure::Transient)?;
            return Ok(ControlFlow::Continue(()));
        }
        Err(ClusterError::Database(_) | ClusterError::Timeout) => {
            return Err(ServiceFailure::Transient);
        }
        Err(_) => return Err(ServiceFailure::Permanent),
    }
    let outcome = observe(
        observation,
        context,
        Utc::now().max(due),
        invoke(due, &mut scope),
    )
    .await;
    let result = if outcome.is_ok() {
        scope.commit(Utc::now()).await
    } else {
        scope.rollback().await
    };
    result.map_err(|_| ServiceFailure::Transient)?;
    Ok(ControlFlow::Continue(()))
}

// Start at admission, never the old due time after a late wake. Project the
// admission clock with monotonic elapsed time while the handler borrows the
// only SQL scope. The owner still advances on its original post-settlement clock.
async fn observe<F: Future>(
    (schedule, skips): (&CronSchedule, &Skips),
    context: &mut ServiceContext,
    admitted: DateTime<Utc>,
    work: F,
) -> F::Output {
    let Some(total) = skips.get() else {
        return work.await;
    };
    count_pending(
        schedule,
        total,
        admitted,
        Instant::now(),
        context.cancelled(),
        work,
    )
    .await
}

async fn count_pending<F: Future>(
    schedule: &CronSchedule,
    total: &watch::Sender<u64>,
    admitted: DateTime<Utc>,
    start: Instant,
    stopping: impl Future<Output = ()>,
    work: F,
) -> F::Output {
    tokio::pin!(stopping);
    tokio::pin!(work);
    let mut after = admitted;
    // Observation must never fail or cancel an admitted occurrence.
    while let Ok(Some(next)) = schedule.next_after(after) {
        let Ok(delay) = (next - admitted).to_std() else {
            break;
        };
        let Some(deadline) = start.checked_add(delay) else {
            break;
        };
        tokio::select! {
            biased;
            result = &mut work => return result,
            () = &mut stopping => break,
            () = tokio::time::sleep_until(deadline) => {}
        }
        total.send_modify(|count| *count += 1);
        // One observed due tick per wake. Do not reconstruct intervening
        // instants if the executor itself was asleep.
        let Ok(elapsed) = chrono::TimeDelta::from_std(start.elapsed()) else {
            break;
        };
        let Some(now) = admitted.checked_add_signed(elapsed) else {
            break;
        };
        after = next.max(now);
    }
    work.await
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;
    use std::future::{pending, ready};

    #[tokio::test]
    async fn late_observation_counts_one_pending_tick_and_completion_wins_a_tie() {
        let schedule = CronSchedule::new("* * * * * *", None).unwrap();
        let (total, mut changes) = watch::channel(0);
        let admitted = "2031-03-01T10:00:00Z".parse().unwrap();
        // Simulate a stalled executor, independently of the machine's UTC clock.
        let late = Instant::now() - Duration::from_secs(5);
        count_pending(&schedule, &total, admitted, late, pending(), ready(())).await;
        assert_eq!(*total.borrow(), 0);
        let result = count_pending(&schedule, &total, admitted, late, pending(), async {
            changes.changed().await.unwrap();
            42
        })
        .await;
        assert_eq!(result, 42);
        assert_eq!(*total.borrow(), 1);
        // Draining must finish the same pending future without counting more ticks.
        count_pending(
            &schedule,
            &total,
            admitted,
            late,
            ready(()),
            tokio::task::yield_now(),
        )
        .await;
        assert_eq!(*total.borrow(), 1);
    }
}
