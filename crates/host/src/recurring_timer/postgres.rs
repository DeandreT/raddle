use std::{ops::ControlFlow, sync::Arc, time::Duration};

use chrono::{DateTime, Utc};
use raddle_postgres::{
    CronSchedule, HandlerFuture, Scope, Store,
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
            async move { run_timer(context, &schedule, &cluster, &lease, &store, &*invoke).await }
        })
    }
}

async fn run_timer<F>(
    mut context: ServiceContext,
    schedule: &CronSchedule,
    cluster: &Cluster,
    lease: &Lease,
    store: &Store,
    invoke: &F,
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
        if run_occurrence(cluster, lease, store, due, invoke)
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
