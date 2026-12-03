use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use raddle_postgres::cluster::{Cluster, ClusterError, LEADER_AGENT, Lease};
use tokio::sync::watch;

use crate::host::ServiceControl;
use crate::{Host, HostError, RestartPolicy, ServiceContext, ServiceFailure};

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
}

impl PostgresAgentReconciler {
    /// Three consecutive ticks observing the same live peer epoch while this
    /// local task is running request a cooperative stop. The tick returns
    /// `true` only after the host joins that task successfully. A cancelled or
    /// timed-out wait leaves the stop requested; tick again to check the join.
    /// Reads use the cluster operation budget; `confirmation_timeout` bounds the
    /// join wait. The reconciler never changes assignments or starts tasks.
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
        };
        let factory = Arc::new(factory);
        self.add_service(
            agent.lease.agent(),
            RestartPolicy::NEVER,
            move |context| {
                let (cluster, lease, factory) = (cluster.clone(), lease.clone(), factory.clone());
                let running = running.clone();
                async move {
                    match cluster.renew(&lease).await {
                        Ok(()) if !*context.shutdown().borrow() => {
                            running.store(true, Ordering::Release);
                            let _running = RunningAgent(running);
                            factory(context, lease).await
                        }
                        Ok(()) | Err(ClusterError::StaleLease) => Ok(()),
                        Err(ClusterError::Database(_) | ClusterError::Timeout) => {
                            Err(ServiceFailure::Transient)
                        }
                        Err(_) => Err(ServiceFailure::Permanent),
                    }
                }
            },
            Some(ServiceControl {
                stop,
                joined: outcome,
            }),
        )?;
        Ok(agent)
    }
}
