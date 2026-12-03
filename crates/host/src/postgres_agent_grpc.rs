use std::time::Duration;

use raddle::wire::WireMessage;
use raddle::{RegistrationError, Request, RuntimeBuilder};
use raddle_grpc::{Authenticated, ClientError, GrpcClient};
use raddle_postgres::cluster::{Assignment, Cluster, ClusterError, Lease};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::PostgresAgentHandle;

/// The only command exposed by a configured agent stop endpoint. It cannot
/// create or lift a hold, or dispatch to another host.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct StopPausedPostgresAgent {
    owner: Uuid,
    agent: String,
    epoch: i64,
}

impl WireMessage for StopPausedPostgresAgent {
    const NAME: &'static str = "raddle.postgres-agent.stop-paused";
    const VERSION: u32 = 1;
}

impl Request for StopPausedPostgresAgent {
    type Reply = ();
    type Error = StopRequestRefused;
}

/// No matching held registration joined successfully.
#[derive(Debug, thiserror::Error)]
#[error("stop of the held agent registration was not confirmed")]
pub struct StopRequestRefused;

impl PostgresAgentHandle {
    /// Binds the one typed stop handler to this local registration. Expose it
    /// explicitly via `GrpcBuilder::request` with a dedicated permission. The
    /// verified principal's tenant must equal this registration's namespace.
    pub fn register_stop_rpc(&self, runtime: &mut RuntimeBuilder) -> Result<(), RegistrationError> {
        let agent = self.clone();
        runtime.handle(move |request: Authenticated<StopPausedPostgresAgent>| {
            let agent = agent.clone();
            async move {
                let target = request.message();
                if request.principal().tenant() != agent.cluster.namespace()
                    || target.owner != agent.lease.owner()
                    || target.agent != agent.lease.agent()
                    || target.epoch != agent.lease.epoch()
                {
                    return Err(StopRequestRefused);
                }
                let held = || async {
                    agent
                        .cluster
                        .paused_agent_epoch(agent.lease.agent())
                        .await
                        .is_ok_and(|epoch| epoch == Some(agent.lease.epoch()))
                };
                if !held().await {
                    return Err(StopRequestRefused);
                }
                agent.request_stop();
                agent.join_stopped().await.map_err(|_| StopRequestRefused)?;
                if !held().await {
                    return Err(StopRequestRefused);
                }
                Ok(())
            }
        })?;
        Ok(())
    }
}

/// Failed to confirm a pause and task stop at the configured owner.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum RemotePostgresAgentStopError {
    /// The hold or assignment could not be verified in PostgreSQL.
    #[error(transparent)]
    Lease(#[from] ClusterError),
    /// The owner's call failed or timed out. The hold is not lifted.
    #[error("remote agent stop unconfirmed: {0}")]
    Rpc(#[from] ClientError),
    /// The hold no longer names this epoch. A stale reply cannot confirm it.
    #[error("agent assignment changed before remote stop confirmation")]
    AssignmentChanged,
}

/// A fixed route to one observed agent assignment. The application configures
/// the channel for the assignment's node incarnation in this cluster; the
/// channel must authenticate the endpoint outside trusted local fixtures.
pub struct RemotePostgresAgent {
    cluster: Cluster,
    target: StopPausedPostgresAgent,
    client: GrpcClient,
}

impl RemotePostgresAgent {
    /// Captures a live assignment and its explicitly configured endpoint.
    /// The assignment is an address, not an authority or proof it still owns.
    pub fn new(cluster: Cluster, assignment: &Assignment, client: GrpcClient) -> Option<Self> {
        let owner = assignment.owner.filter(|_| assignment.live)?;
        Some(Self {
            cluster,
            target: StopPausedPostgresAgent {
                owner,
                agent: assignment.agent.clone(),
                epoch: assignment.epoch,
            },
            client,
        })
    }

    /// Persists the hold with current leadership before invoking the exact
    /// owner. The RPC deadline covers the call to the owner; PostgreSQL
    /// operations have their own coordinator deadlines. A failed or lost reply
    /// does not prove whether the task stopped. Retry this same route while the
    /// hold remains; resume separately only when safe to let a successor run.
    pub async fn pause(
        &mut self,
        leadership: &Lease,
        bearer: &str,
        rpc_timeout: Duration,
    ) -> Result<(), RemotePostgresAgentStopError> {
        self.cluster
            .pause_agent_at(
                leadership,
                &self.target.agent,
                self.target.owner,
                self.target.epoch,
            )
            .await?;
        self.client
            .invoke(&self.target, bearer, rpc_timeout)
            .await?;
        if self.cluster.paused_agent_epoch(&self.target.agent).await? != Some(self.target.epoch) {
            return Err(RemotePostgresAgentStopError::AssignmentChanged);
        }
        Ok(())
    }
}
