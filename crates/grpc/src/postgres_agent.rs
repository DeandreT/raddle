//! Owner-addressed PostgreSQL agent control over authenticated Dispatch.

mod broadcast;
mod start;
#[cfg(feature = "messaging")]
pub use broadcast::{NodeBroadcast, NodeBroadcastError, PostgresNodeRoutes, broadcast_to_nodes};
pub use broadcast::{
    PostgresBroadcastError, PostgresBroadcastRefused, PostgresBroadcastReport,
    PostgresNodeBroadcast, PostgresNodeInbox,
};
pub use start::command::{
    PostgresAgentCommand, PostgresAgentCommandError, PostgresAgentCommandRefused,
    forward_postgres_agent_command,
};
pub use start::{PostgresStartEndpoint, StartPostgresAgent, StartRequestRefused};

use std::{collections::BTreeMap, time::Duration};

use raddle::{RegistrationError, Request, RuntimeBuilder, wire::WireMessage};
use raddle_host::{HostError, PostgresAgentHandle};
use raddle_postgres::cluster::{Assignment, LEADER_AGENT, Lease};
use serde::{Deserialize, Serialize};
use tokio::time::Instant;
use uuid::Uuid;

use crate::{Authenticated, ClientError, GrpcClient};

/// Requests a persistent hold and joined stop of one observed generation.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PausePostgresAgent {
    namespace: String,
    owner: Uuid,
    agent: String,
    epoch: i64,
    leader_epoch: i64,
}

impl WireMessage for PausePostgresAgent {
    const NAME: &'static str = "raddle.postgres-agent.pause";
    const VERSION: u32 = 1;
}

impl Request for PausePostgresAgent {
    type Reply = ();
    type Error = PauseRequestRefused;
}

/// The requested generation could not be held and its stop confirmed.
#[derive(Debug, thiserror::Error)]
#[error("registered PostgreSQL agent pause unconfirmed")]
pub struct PauseRequestRefused;

/// The explicit allowlist of running agent registrations at one owner.
pub struct PostgresPauseEndpoint {
    namespace: String,
    owner: Uuid,
    routes: BTreeMap<String, PostgresAgentHandle>,
}

impl PostgresPauseEndpoint {
    /// Registers distinct agents on one namespace and node incarnation.
    pub fn new(agents: Vec<PostgresAgentHandle>) -> Result<Self, HostError> {
        let Some(first) = agents.first() else {
            return Err(HostError::Invalid(
                "a pause endpoint needs a registered agent",
            ));
        };
        let namespace = first.lease().namespace().to_owned();
        let owner = first.lease().owner();
        let mut routes = BTreeMap::new();
        for agent in agents {
            let lease = agent.lease();
            if lease.namespace() != namespace
                || lease.owner() != owner
                || routes.insert(lease.agent().to_owned(), agent).is_some()
            {
                return Err(HostError::Invalid(
                    "pause registrations must name distinct agents on one member",
                ));
            }
        }
        Ok(Self {
            namespace,
            owner,
            routes,
        })
    }

    /// Binds the typed pause handler. Expose it explicitly with
    /// [`crate::GrpcBuilder::request`] and a dedicated permission. The
    /// authenticator must bind each principal's subject to its member UUID.
    pub fn register_pause(self, runtime: &mut RuntimeBuilder) -> Result<(), RegistrationError> {
        runtime.handle_system(move |request: Authenticated<PausePostgresAgent>| {
            let target = request.message();
            let leader = request.principal().subject().parse::<Uuid>();
            let route = self
                .routes
                .get(&target.agent)
                .filter(|route| route.lease().epoch() == target.epoch)
                .cloned();
            let allowed = request.principal().tenant() == self.namespace
                && target.namespace == self.namespace
                && target.owner == self.owner;
            let leader_epoch = target.leader_epoch;
            let deadline = request.context().deadline();
            async move {
                let (true, Some(route), Ok(leader)) = (allowed, route, leader) else {
                    return Err(PauseRequestRefused);
                };
                route
                    .pause_from(
                        leader,
                        leader_epoch,
                        deadline.saturating_duration_since(Instant::now()),
                    )
                    .await
                    .map_err(|_| PauseRequestRefused)
            }
        })?;
        Ok(())
    }
}

/// An application-configured gRPC address for one named agent's owner.
pub struct RemotePostgresAgent {
    owner: Uuid,
    agent: String,
    client: GrpcClient,
}

impl RemotePostgresAgent {
    /// The channel must authenticate the intended endpoint outside local fixtures.
    pub fn new(owner: Uuid, agent: &str, client: GrpcClient) -> Self {
        Self {
            owner,
            agent: agent.to_owned(),
            client,
        }
    }

    /// Asks the owner to hold this exact generation and confirm joined exit.
    /// A timeout leaves the result unconfirmed; retry the same observation.
    /// Resume is a separate leadership operation.
    pub async fn pause(
        &mut self,
        namespace: &str,
        leadership: &Lease,
        assignment: &Assignment,
        bearer: &str,
        timeout: Duration,
    ) -> Result<(), ClientError> {
        if !assignment.live
            || assignment.owner != Some(self.owner)
            || assignment.agent != self.agent
            || leadership.agent() != LEADER_AGENT
            || leadership.namespace() != namespace
        {
            return Err(ClientError::InvalidInput);
        }
        self.client
            .invoke(
                &PausePostgresAgent {
                    namespace: namespace.to_owned(),
                    owner: self.owner,
                    agent: self.agent.clone(),
                    epoch: assignment.epoch,
                    leader_epoch: leadership.epoch(),
                },
                bearer,
                timeout,
            )
            .await
    }
}
