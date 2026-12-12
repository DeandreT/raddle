use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use raddle_postgres::cluster::{Cluster, ClusterError, LEADER_AGENT, Lease};
use tokio::sync::watch;
#[cfg(feature = "postgres-agent-remote")]
use uuid::Uuid;

use crate::host::ServiceControl;
use crate::{Host, HostError, RestartPolicy, ServiceContext, ServiceFailure};

/// A lease check failed or the local agent stop could not be confirmed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PostgresAgentStopError {
    /// The database could not confirm the hold for this assignment.
    #[error(transparent)]
    Lease(#[from] ClusterError),
    /// The local service reported failure or panicked.
    #[error("local agent task failed: {0:?}")]
    TaskFailed(ServiceFailure),
    /// No successful local join was observed.
    #[error("local agent stop unconfirmed")]
    Unconfirmed,
}

/// Control of one registered agent lease on this local host.
#[derive(Clone)]
pub struct PostgresAgentHandle {
    pub(super) cluster: Cluster,
    pub(super) lease: Lease,
    pub(super) stop: watch::Sender<bool>,
    pub(super) joined: watch::Receiver<Option<Result<(), ServiceFailure>>>,
}

impl PostgresAgentHandle {
    /// Joins this local copy only when a newer live assignment supersedes it.
    /// A vacancy, missing row or hold is not evidence of a running successor.
    /// This never changes the assignment or sends a remote stop.
    pub async fn join_surplus(
        &self,
        confirmation_timeout: Duration,
    ) -> Result<bool, PostgresAgentStopError> {
        if self.joined.borrow().is_some() {
            return Ok(false);
        }
        let superseded = self.cluster.assignments(256).await?.iter().any(|row| {
            row.agent == self.lease.agent() && row.live && row.epoch > self.lease.epoch()
        });
        if !superseded {
            return Ok(false);
        }
        self.stop_and_join(confirmation_timeout).await?;
        Ok(true)
    }

    /// Opt-in repair of a lost ordinary placement. Only the still-authorized
    /// local registration can join its task and obtain a fresh generation.
    /// Register the returned lease with `Host::postgres_agent` before running it.
    pub async fn restore_lost_assignment(
        &self,
        confirmation_timeout: Duration,
    ) -> Result<Option<Lease>, PostgresAgentStopError> {
        if !self.cluster.can_restore_agent(&self.lease).await? {
            return Ok(None);
        }
        self.stop_and_join(confirmation_timeout).await?;
        Ok(Some(self.cluster.restore_joined_agent(&self.lease).await?))
    }

    /// The issued lease captured by this named local registration.
    #[cfg(feature = "postgres-agent-remote")]
    pub fn lease(&self) -> &Lease {
        &self.lease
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
        self.stop_and_join(confirmation_timeout).await
    }

    /// Persists the hold for this registration under an authenticated leader,
    /// then confirms the joined stop only while the same generation is held.
    /// The adapter must verify the caller and that the request names this lease.
    #[cfg(feature = "postgres-agent-remote")]
    pub async fn pause_from(
        &self,
        authenticated_leader: Uuid,
        leader_epoch: i64,
        confirmation_timeout: Duration,
    ) -> Result<(), PostgresAgentStopError> {
        self.cluster
            .pause_agent_if_owned_from(authenticated_leader, leader_epoch, &self.lease)
            .await?;
        self.stop_and_join(confirmation_timeout).await?;
        if self.cluster.paused_agent_epoch(self.lease.agent()).await? != Some(self.lease.epoch()) {
            return Err(ClusterError::StaleLease.into());
        }
        Ok(())
    }

    pub(super) async fn stop_and_join(
        &self,
        confirmation_timeout: Duration,
    ) -> Result<(), PostgresAgentStopError> {
        self.stop.send_replace(true);
        let mut joined = self.joined.clone();
        tokio::time::timeout(confirmation_timeout, async {
            let result = joined
                .wait_for(Option::is_some)
                .await
                .map_err(|_| PostgresAgentStopError::Unconfirmed)?;
            match *result {
                Some(Err(reason)) => Err(PostgresAgentStopError::TaskFailed(reason)),
                Some(Ok(())) => Ok(()),
                None => Err(PostgresAgentStopError::Unconfirmed),
            }
        })
        .await
        .map_err(|_| PostgresAgentStopError::Unconfirmed)?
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
        if self.mode() == crate::RuntimeMode::ProjectionWarmup {
            return Err(HostError::ModeDisallows {
                mode: self.mode(),
                service_kind: "ordinary cluster agent",
            });
        }
        if lease.agent() == LEADER_AGENT {
            return Err(HostError::Invalid("leadership is not an application agent"));
        }
        let (stop, _) = watch::channel(false);
        let (outcome, joined) = watch::channel(None);
        let agent = PostgresAgentHandle {
            cluster: cluster.clone(),
            lease: lease.clone(),
            stop: stop.clone(),
            joined,
        };
        let factory = Arc::new(factory);
        self.add_service(
            agent.lease.agent(),
            RestartPolicy::NEVER,
            move |context| {
                let (cluster, lease, factory) = (cluster.clone(), lease.clone(), factory.clone());
                async move {
                    match cluster.renew(&lease).await {
                        Ok(()) if !*context.shutdown().borrow() => factory(context, lease).await,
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
