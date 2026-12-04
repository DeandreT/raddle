use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use raddle_postgres::cluster::{Cluster, ClusterError, LEADER_AGENT, Lease};
use tokio::sync::watch;

use crate::host::ServiceControl;
use crate::{Host, HostError, RestartPolicy, ServiceContext, ServiceFailure, ServiceState};

enum RecoveryState {
    Unavailable,
    Running(Lease),
    Waiting(Lease),
    RestartRequested,
    RepairRequested,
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
    recovery: Option<watch::Sender<RecoveryState>>,
}

impl PostgresAgentHandle {
    /// Whether this local registration's application future is active.
    /// This is neither readiness nor evidence that its database lease is live.
    pub fn is_running(&self) -> bool {
        self.running.load(Ordering::Acquire)
    }

    /// Gets a handle scoped to the running generation of an opt-in registration.
    /// After repair, older handles cannot pause the replacement generation.
    pub fn running_generation(&self) -> Option<Self> {
        let RecoveryState::Running(lease) = &*self.recovery.as_ref()?.borrow() else {
            return None;
        };
        Some(Self {
            lease: lease.clone(),
            ..self.clone()
        })
    }

    /// Creates a caller-ticked reconciler for this local registration. Keep it
    /// across ticks so it can distinguish sustained and transient observations.
    pub fn reconciler(&self) -> PostgresAgentReconciler {
        PostgresAgentReconciler {
            agent: self.clone(),
            peer: None,
            stop_pending: false,
            missing_ticks: 0,
            lost: None,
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
    lost: Option<(i64, u8)>,
}

impl PostgresAgentReconciler {
    /// For an opt-in registration, requests a new run after three consecutive
    /// observations of a cleanly exited task with the same live assignment.
    /// `true` means a start request was queued, not that the task is running or
    /// ready. The host revalidates the lease before calling the
    /// factory. A hold, lost assignment, or stop request prevents a restart.
    pub async fn tick_missing(&mut self) -> Result<bool, ClusterError> {
        let Some(recovery) = &self.agent.recovery else {
            return Ok(false);
        };
        let lease = match &*recovery.borrow() {
            RecoveryState::Waiting(lease) if !*self.agent.stop.borrow() => Some(lease.clone()),
            _ => None,
        };
        let Some(lease) = lease else {
            self.missing_ticks = 0;
            return Ok(false);
        };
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
        Ok(recovery.send_if_modified(|state| {
            if !matches!(state, RecoveryState::Waiting(current) if current.epoch() == lease.epoch())
                || *self.agent.stop.borrow()
            {
                return false;
            }
            *state = RecoveryState::RestartRequested;
            true
        }))
    }

    /// After three consecutive observations of a missing placement with
    /// matching durable authority, queues an owner-local repair. The supervisor
    /// waits for the old run to exit before attempting to claim a fresh fence.
    /// `true` means queued; observe the replacement's readiness separately.
    pub async fn tick_lost_assignment(&mut self) -> Result<bool, ClusterError> {
        let Some(current) = self.agent.running_generation() else {
            self.lost = None;
            return Ok(false);
        };
        if *current.stop.borrow() || !current.is_running() {
            self.lost = None;
            return Ok(false);
        }
        let lease = &current.lease;
        let repairable = current
            .cluster
            .can_repair_assignment(lease)
            .await
            .inspect_err(|_| {
                self.lost = None;
            })?;
        if !repairable {
            self.lost = None;
            return Ok(false);
        }
        let count = match self.lost {
            Some((epoch, count)) if epoch == lease.epoch() => count + 1,
            _ => 1,
        };
        self.lost = Some((lease.epoch(), count));
        if count < 3 {
            return Ok(false);
        }
        self.lost = None;
        let Some(recovery) = &current.recovery else {
            return Ok(false);
        };
        Ok(recovery.send_if_modified(|state| {
            if !matches!(state, RecoveryState::Running(active) if active.epoch() == lease.epoch())
                || *current.stop.borrow()
            {
                return false;
            }
            *state = RecoveryState::RepairRequested;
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
            let current = self.agent.running_generation();
            if self.agent.recovery.is_some() && current.is_none() {
                self.peer = None;
                return Ok(false);
            }
            let lease = &current.as_ref().unwrap_or(&self.agent).lease;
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

struct RecoveryRegistration(watch::Sender<RecoveryState>);

impl Drop for RecoveryRegistration {
    fn drop(&mut self) {
        self.0.send_replace(RecoveryState::Unavailable);
    }
}

async fn run_agent<F, Fut>(
    mut context: ServiceContext,
    cluster: Cluster,
    mut lease: Lease,
    factory: Arc<F>,
    running: Arc<AtomicBool>,
    recovery: Option<watch::Sender<RecoveryState>>,
) -> Result<(), ServiceFailure>
where
    F: Fn(ServiceContext, Lease) -> Fut,
    Fut: Future<Output = Result<(), ServiceFailure>>,
{
    let recovery = recovery.map(RecoveryRegistration);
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
        let Some(recovery) = &recovery else {
            running.store(true, Ordering::Release);
            let _running = RunningAgent(running);
            return factory(context, lease).await;
        };
        run_repairable_attempt(&mut context, &lease, factory.as_ref(), &running, recovery).await?;
        let Some(next_attempt) = context.attempt.checked_add(1) else {
            return Ok(());
        };
        if *context.shutdown.borrow() {
            return Ok(());
        }
        let mut request = recovery.0.subscribe();
        let waiting = recovery.0.send_if_modified(|state| {
            if matches!(state, RecoveryState::RepairRequested) {
                return false;
            }
            *state = RecoveryState::Waiting(lease.clone());
            true
        });
        context
            .status
            .send_modify(|status| status.state = ServiceState::Stopped);
        if waiting {
            tokio::select! {
                biased;
                _ = context.cancelled() => return Ok(()),
                _ = request.wait_for(|state| matches!(state, RecoveryState::RestartRequested)) => {}
            }
        } else {
            recovery.0.send_replace(RecoveryState::Unavailable);
            match cluster.repair_assignment(&lease).await {
                Ok(Some(fresh)) => lease = fresh,
                Ok(None) => return Ok(()),
                Err(ClusterError::Database(_) | ClusterError::Timeout) => {
                    return Err(ServiceFailure::Transient);
                }
                Err(_) => return Err(ServiceFailure::Permanent),
            }
        }
        context.attempt = next_attempt;
        context.status.send_modify(|status| {
            status.attempt = next_attempt;
            status.state = ServiceState::Starting;
        });
    }
}

async fn run_repairable_attempt<F, Fut>(
    context: &mut ServiceContext,
    lease: &Lease,
    factory: &F,
    running: &Arc<AtomicBool>,
    recovery: &RecoveryRegistration,
) -> Result<(), ServiceFailure>
where
    F: Fn(ServiceContext, Lease) -> Fut,
    Fut: Future<Output = Result<(), ServiceFailure>>,
{
    let (stop, shutdown) = watch::channel(false);
    let attempt = ServiceContext {
        shutdown,
        status: context.status.clone(),
        attempt: context.attempt,
    };
    let mut request = recovery.0.subscribe();
    running.store(true, Ordering::Release);
    let _running = RunningAgent(running.clone());
    recovery
        .0
        .send_replace(RecoveryState::Running(lease.clone()));
    let work = factory(attempt, lease.clone());
    tokio::pin!(work);
    tokio::select! {
        biased;
        _ = context.cancelled() => {}
        _ = request.wait_for(|state| matches!(state, RecoveryState::RepairRequested)) => {}
        result = &mut work => return result,
    }
    stop.send_replace(true);
    work.await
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
    /// exit. The application schedules `tick_missing` to restart under an
    /// intact lease, or `tick_lost_assignment` to repair and replace a run
    /// whose placement vanished. Failures still use the normal host path.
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
        let (recovery, _) = watch::channel(RecoveryState::Unavailable);
        self.add_postgres_agent(cluster, lease, factory, Some(recovery))
    }

    fn add_postgres_agent<F, Fut>(
        &mut self,
        cluster: Cluster,
        lease: Lease,
        factory: F,
        recovery: Option<watch::Sender<RecoveryState>>,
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
            recovery: recovery.clone(),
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
                    recovery.clone(),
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
