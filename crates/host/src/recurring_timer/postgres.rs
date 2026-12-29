use std::{ops::ControlFlow, sync::Arc, time::Duration};

use chrono::{DateTime, Utc};
use raddle::wire::Envelope;
use raddle_postgres::{
    CronSchedule, Error, HandlerFuture, RecurringTimer, ScheduleKey, Scope, Store,
    cluster::{Cluster, ClusterError, Lease, Node},
};
use tracing::Instrument;

use crate::{Host, HostError, PostgresAgentStart, ServiceContext, ServiceFailure};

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
        self.postgres_startable_agent(cluster.clone(), member, agent, move |context, lease| {
            let (schedule, cluster, store, invoke) = (
                schedule.clone(),
                cluster.clone(),
                store.clone(),
                invoke.clone(),
            );
            async move {
                let first = schedule
                    .next_after(Utc::now())
                    .map_err(|_| ServiceFailure::Permanent)?;
                run_timer(context, &schedule, lease.agent(), first, |due| {
                    run_occurrence(&cluster, &lease, &store, due, &*invoke)
                })
                .await
            }
        })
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
        self.postgres_startable_agent(cluster.clone(), member, agent, move |context, lease| {
            let (cluster, key, store, invoke) =
                (cluster.clone(), key.clone(), store.clone(), invoke.clone());
            async move {
                let timer = match store.adopt_recurring_timer(&key, &cluster, &lease).await {
                    Ok(timer) => timer,
                    Err(Error::Cluster(ClusterError::StaleLease) | Error::ScheduleCancelled) => {
                        return Ok(());
                    }
                    Err(
                        Error::Database(_)
                        | Error::Cluster(ClusterError::Database(_) | ClusterError::Timeout),
                    ) => return Err(ServiceFailure::Transient),
                    Err(_) => return Err(ServiceFailure::Permanent),
                };
                run_timer(
                    context,
                    timer.schedule(),
                    key.name(),
                    Some(timer.first_due()),
                    |due| run_registered(&timer, due, &*invoke),
                )
                .await
            }
        })
    }
}

async fn run_timer<F, Fut>(
    mut context: ServiceContext,
    schedule: &CronSchedule,
    name: &str,
    mut next: Option<DateTime<Utc>>,
    fire: F,
) -> Result<(), ServiceFailure>
where
    F: Fn(DateTime<Utc>) -> Fut,
    Fut: Future<Output = Result<ControlFlow<()>, ServiceFailure>>,
{
    context.set_ready(true);
    while let Some(due) = next {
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
            schedule.name = name,
            schedule.occurrence = %due,
        );
        if fire(due).instrument(occurrence).await?.is_break() {
            return Ok(());
        }
        next = schedule
            .next_after(Utc::now().max(due))
            .map_err(|_| ServiceFailure::Permanent)?;
    }
    Ok(())
}

async fn run_registered<F>(
    timer: &RecurringTimer,
    due: DateTime<Utc>,
    invoke: &F,
) -> Result<ControlFlow<()>, ServiceFailure>
where
    F: for<'a> Fn(Envelope, &'a mut Scope<'static>) -> HandlerFuture<'a>,
{
    let (envelope, mut scope) = match timer.begin_occurrence(due).await {
        Ok(Some(occurrence)) => occurrence,
        Ok(None) => return Ok(ControlFlow::Continue(())),
        Err(Error::Cluster(ClusterError::StaleLease) | Error::ScheduleCancelled) => {
            return Ok(ControlFlow::Break(()));
        }
        Err(Error::Cluster(ClusterError::Database(error)))
            if error
                .as_database_error()
                .is_some_and(|err| err.code().as_deref() == Some("55P03")) =>
        {
            return Ok(ControlFlow::Continue(()));
        }
        Err(
            Error::Database(_) | Error::Cluster(ClusterError::Database(_) | ClusterError::Timeout),
        ) => return Err(ServiceFailure::Transient),
        Err(_) => return Err(ServiceFailure::Permanent),
    };
    let result = if invoke(envelope, &mut scope).await.is_ok() {
        scope.commit(Utc::now()).await
    } else {
        scope.rollback().await
    };
    result.map_err(|_| ServiceFailure::Transient)?;
    Ok(ControlFlow::Continue(()))
}

async fn run_occurrence<F>(
    cluster: &Cluster,
    lease: &Lease,
    store: &Store,
    due: DateTime<Utc>,
    invoke: &F,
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
    let result = if invoke(due, &mut scope).await.is_ok() {
        scope.commit(Utc::now()).await
    } else {
        scope.rollback().await
    };
    result.map_err(|_| ServiceFailure::Transient)?;
    Ok(ControlFlow::Continue(()))
}
