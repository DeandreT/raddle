use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use raddle_postgres::cluster::{Cluster, ClusterError, LEADER_AGENT, Lease};
use tokio::sync::watch;

use crate::host::ServiceControl;
use crate::{Host, HostError, RestartPolicy, ServiceContext, ServiceFailure, ServiceState};

#[derive(Clone, Copy, PartialEq, Eq)]
enum MissingTask {
    Unavailable,
    Waiting,
    Requested,
}

/// A pause could not be persisted or the local stop could not be confirmed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PostgresAgentStopError {
    /// The database could not confirm the hold for this assignment.
    #[error(transparent)]
    Lease(#[from] ClusterError),
    /// The hold persisted, but the service reported failure or panicked.
    #[error("agent lease paused; local task failed: {0:?}")]
    TaskFailed(ServiceFailure),
    /// The hold persisted, but no successful join was observed.
    #[error("agent lease paused; local task stop unconfirmed")]
    Unconfirmed,
}

/// Control of one registered agent lease on this local host.
#[derive(Clone)]
pub struct PostgresAgentHandle {
    cluster: Cluster,
    lease: Lease,
    stop: watch::Sender<bool>,
    joined: watch::Receiver<Option<Result<(), ServiceFailure>>>,
    running: Arc<AtomicBool>,
    missing: Option<watch::Sender<MissingTask>>,
}

impl PostgresAgentHandle {
    /// Whether this local registration's application future is active.
    /// This is neither readiness nor evidence that its database lease is live.
    pub fn is_running(&self) -> bool {
        self.running.load(Ordering::Acquire)
    }

    /// Creates a caller-ticked reconciler for this local registration. Keep it
    /// across ticks so it can distinguish sustained and transient observations.
    pub fn reconciler(&self) -> PostgresAgentReconciler {
        PostgresAgentReconciler {
            agent: self.clone(),
            peer: None,
            stop_pending: false,
            missing_ticks: 0,
        }
    }

    /// Persists the hold for this lease's epoch, requests cooperative stop, and
    /// confirms success only after the local host joins a successful task exit.
    /// The deadline applies to confirmation after persistence. An unconfirmed
    /// stop leaves the hold and cancellation request in place; retry to wait
    /// again. Do not resume until the task has stopped.
    pub async fn pause(
        &self,
        leadership: &Lease,
        confirmation_timeout: Duration,
    ) -> Result<(), PostgresAgentStopError> {
        self.cluster
            .pause_agent_if_owned(leadership, &self.lease)
            .await?;
        self.stop.send_replace(true);
        match tokio::time::timeout(confirmation_timeout, self.joined_outcome()).await {
            Ok(Some(Ok(()))) => Ok(()),
            Ok(Some(Err(reason))) => Err(PostgresAgentStopError::TaskFailed(reason)),
            _ => Err(PostgresAgentStopError::Unconfirmed),
        }
    }

    async fn joined_outcome(&self) -> Option<Result<(), ServiceFailure>> {
        let mut joined = self.joined.clone();
        joined
            .wait_for(Option::is_some)
            .await
            .ok()
            .and_then(|value| *value)
    }
}

/// A local reconciliation tick could not observe ownership or confirm a stop.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PostgresAgentReconcileError {
    /// PostgreSQL did not return an assignment snapshot.
    #[error(transparent)]
    Cluster(#[from] ClusterError),
    /// The supervisor joined a task that failed or panicked.
    #[error("surplus agent task failed: {0:?}")]
    TaskFailed(ServiceFailure),
    /// The supervisor did not confirm a successful join before the deadline.
    #[error("surplus agent stop unconfirmed")]
    Unconfirmed,
}

/// Reconciles one local hosted agent registration against its database assignment.
pub struct PostgresAgentReconciler {
    agent: PostgresAgentHandle,
    peer: Option<(i64, u8)>,
    stop_pending: bool,
    missing_ticks: u8,
}

impl PostgresAgentReconciler {
    /// For an opt-in registration, requests a new run after three consecutive
    /// observations of a cleanly exited task with the same live assignment.
    /// `true` means a start request was queued, not that the task is running or
    /// ready. The host revalidates the lease before calling the
    /// factory. A hold, lost assignment, or stop request prevents a restart.
    pub async fn tick_missing(&mut self) -> Result<bool, ClusterError> {
        let Some(missing) = &self.agent.missing else {
            return Ok(false);
        };
        if *self.agent.stop.borrow() || *missing.borrow() != MissingTask::Waiting {
            self.missing_ticks = 0;
            return Ok(false);
        }
        let lease = &self.agent.lease;
        let assignments = self.agent.cluster.assignments(256).await.inspect_err(|_| {
            self.missing_ticks = 0;
        })?;
        if !assignments.into_iter().any(|assignment| {
            assignment.agent == lease.agent()
                && assignment.live
                && assignment.owner == Some(lease.owner())
                && assignment.epoch == lease.epoch()
        }) {
            self.missing_ticks = 0;
            return Ok(false);
        }
        self.missing_ticks += 1;
        if self.missing_ticks < 3 {
            return Ok(false);
        }
        self.missing_ticks = 0;
        Ok(missing.send_if_modified(|state| {
            if *state != MissingTask::Waiting || *self.agent.stop.borrow() {
                return false;
            }
            *state = MissingTask::Requested;
            true
        }))
    }

    /// Three consecutive ticks observing the same live peer epoch while this
    /// local task is running request a cooperative stop. The tick returns
    /// `true` only after the host joins that task successfully. A cancelled or
    /// timed-out wait leaves the stop requested; tick again to check the join.
    /// Reads use the cluster operation budget; `confirmation_timeout` bounds the
    /// join wait. This surplus check never changes assignments or starts tasks.
    pub async fn tick(
        &mut self,
        confirmation_timeout: Duration,
    ) -> Result<bool, PostgresAgentReconcileError> {
        if !self.stop_pending {
            if !self.agent.is_running() {
                self.peer = None;
                return Ok(false);
            }
            let assignments = self.agent.cluster.assignments(256).await.inspect_err(|_| {
                self.peer = None;
            })?;
            let lease = &self.agent.lease;
            let Some(peer) = assignments.into_iter().find(|assignment| {
                assignment.agent == lease.agent()
                    && assignment.live
                    && assignment.owner.is_some_and(|owner| owner != lease.owner())
                    && assignment.epoch > lease.epoch()
            }) else {
                self.peer = None;
                return Ok(false);
            };
            let count = match self.peer {
                Some((epoch, count)) if epoch == peer.epoch => count + 1,
                _ => 1,
            };
            self.peer = Some((peer.epoch, count));
            if count < 3 {
                return Ok(false);
            }
            self.stop_pending = true;
            self.agent.stop.send_replace(true);
        }

        match tokio::time::timeout(confirmation_timeout, self.agent.joined_outcome()).await {
            Ok(Some(Ok(()))) => {
                self.stop_pending = false;
                self.peer = None;
                Ok(true)
            }
            Ok(Some(Err(reason))) => Err(PostgresAgentReconcileError::TaskFailed(reason)),
            _ => Err(PostgresAgentReconcileError::Unconfirmed),
        }
    }
}

struct RunningAgent(Arc<AtomicBool>);

impl Drop for RunningAgent {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

struct RecoveryRegistration(watch::Sender<MissingTask>);

impl Drop for RecoveryRegistration {
    fn drop(&mut self) {
        self.0.send_replace(MissingTask::Unavailable);
    }
}

async fn run_agent<F, Fut>(
    mut context: ServiceContext,
    cluster: Cluster,
    lease: Lease,
    factory: Arc<F>,
    running: Arc<AtomicBool>,
    missing: Option<watch::Sender<MissingTask>>,
) -> Result<(), ServiceFailure>
where
    F: Fn(ServiceContext, Lease) -> Fut,
    Fut: Future<Output = Result<(), ServiceFailure>>,
{
    let recovery = missing.map(RecoveryRegistration);
    loop {
        if *context.shutdown.borrow() {
            return Ok(());
        }
        match cluster.renew(&lease).await {
            Ok(()) if !*context.shutdown.borrow() => {}
            Ok(()) | Err(ClusterError::StaleLease) => return Ok(()),
            Err(ClusterError::Database(_) | ClusterError::Timeout) => {
                return Err(ServiceFailure::Transient);
            }
            Err(_) => return Err(ServiceFailure::Permanent),
        }
        {
            running.store(true, Ordering::Release);
            let _running = RunningAgent(running.clone());
            let attempt = ServiceContext {
                shutdown: context.shutdown.clone(),
                status: context.status.clone(),
                attempt: context.attempt,
            };
            factory(attempt, lease.clone()).await?;
        }
        let (Some(recovery), Some(next_attempt)) = (&recovery, context.attempt.checked_add(1))
        else {
            return Ok(());
        };
        context
            .status
            .send_modify(|status| status.state = ServiceState::Stopped);
        let mut request = recovery.0.subscribe();
        recovery.0.send_replace(MissingTask::Waiting);
        tokio::select! {
            biased;
            _ = context.cancelled() => return Ok(()),
            _ = request.wait_for(|state| *state == MissingTask::Requested) => {}
        }
        context.attempt = next_attempt;
        context.status.send_modify(|status| {
            status.attempt = next_attempt;
            status.state = ServiceState::Starting;
        });
    }
}

impl Host {
    /// Registers one local service for a previously acquired ordinary agent
    /// lease, under the lease's name. The host checks the lease at startup.
    /// The factory gets the lease for `Scope::enforce_agent` and a context
    /// that observes both whole-host shutdown and this agent's local stop.
    ///
    /// Each registration runs at most once. The application still owns
    /// member heartbeats, lease renewal, and acquisition after resume.
    pub fn postgres_agent<F, Fut>(
        &mut self,
        cluster: Cluster,
        lease: Lease,
        factory: F,
    ) -> Result<PostgresAgentHandle, HostError>
    where
        F: Fn(ServiceContext, Lease) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), ServiceFailure>> + Send + 'static,
    {
        self.add_postgres_agent(cluster, lease, factory, None)
    }

    /// Registers a named agent whose factory remains available after a clean
    /// exit. The application must schedule `PostgresAgentReconciler::tick_missing`
    /// to request another run. Failures still use the normal host failure path.
    /// At most 255 runs are allowed per registration, with fresh service
    /// contexts. A revoked or paused lease cannot start another run, and resume
    /// still requires acquiring and registering a fresh lease.
    pub fn postgres_reconciled_agent<F, Fut>(
        &mut self,
        cluster: Cluster,
        lease: Lease,
        factory: F,
    ) -> Result<PostgresAgentHandle, HostError>
    where
        F: Fn(ServiceContext, Lease) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), ServiceFailure>> + Send + 'static,
    {
        let (missing, _) = watch::channel(MissingTask::Unavailable);
        self.add_postgres_agent(cluster, lease, factory, Some(missing))
    }

    fn add_postgres_agent<F, Fut>(
        &mut self,
        cluster: Cluster,
        lease: Lease,
        factory: F,
        missing: Option<watch::Sender<MissingTask>>,
    ) -> Result<PostgresAgentHandle, HostError>
    where
        F: Fn(ServiceContext, Lease) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), ServiceFailure>> + Send + 'static,
    {
        if lease.agent() == LEADER_AGENT {
            return Err(HostError::Invalid("leadership is not an application agent"));
        }
        let (stop, _) = watch::channel(false);
        let (outcome, joined) = watch::channel(None);
        let running = Arc::new(AtomicBool::new(false));
        let agent = PostgresAgentHandle {
            cluster: cluster.clone(),
            lease: lease.clone(),
            stop: stop.clone(),
            joined,
            running: running.clone(),
            missing: missing.clone(),
        };
        let factory = Arc::new(factory);
        self.add_service(
            agent.lease.agent(),
            RestartPolicy::NEVER,
            move |context| {
                run_agent(
                    context,
                    cluster.clone(),
                    lease.clone(),
                    factory.clone(),
                    running.clone(),
                    missing.clone(),
                )
            },
            Some(ServiceControl {
                stop,
                joined: outcome,
            }),
        )?;
        Ok(agent)
    }
}
