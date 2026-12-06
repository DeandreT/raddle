use std::{sync::Arc, time::Duration};

use chrono::Utc;
use raddle::{
    RegistrationError, Request, RuntimeBuilder,
    wire::{Envelope, WireError, WireMessage},
};
use raddle_grpc::{Authenticated, ClientError};
use raddle_postgres::{
    HandlerFuture, Scope, Store,
    cluster::{ClusterError, Lease},
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{PostgresAgentPlacement, PostgresStartEndpoint};
use crate::PostgresAgentStart;

/// A command addressed to one active PostgreSQL agent generation.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PostgresAgentCommand {
    namespace: String,
    destination: Uuid,
    agent: String,
    epoch: i64,
    envelope: Vec<u8>,
}

impl WireMessage for PostgresAgentCommand {
    const NAME: &'static str = "raddle.postgres-agent.command";
    const VERSION: u32 = 1;
}

impl Request for PostgresAgentCommand {
    type Reply = ();
    type Error = PostgresAgentCommandRefused;
}

/// The recipient did not confirm a fenced command transaction.
#[derive(Debug, thiserror::Error)]
#[error("PostgreSQL agent command refused")]
pub struct PostgresAgentCommandRefused;

/// Failure to route or confirm an agent command.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PostgresAgentCommandError {
    /// The assignment could not be read.
    #[error(transparent)]
    Cluster(#[from] ClusterError),
    /// The command envelope could not be encoded.
    #[error(transparent)]
    Wire(#[from] WireError),
    /// The named ordinary agent has no active assignment.
    #[error("ordinary agent has no active owner")]
    Unassigned,
    /// The active incarnation has no configured control route.
    #[error("no command route for active agent owner")]
    Unrouted,
    /// The owner did not confirm the command. Its outcome may be unknown.
    #[error(transparent)]
    Unconfirmed(#[from] ClientError),
}

impl PostgresAgentPlacement {
    /// Sends a command to the currently assigned incarnation using its configured
    /// control route, from any live member. A reply confirms the owner's SQL
    /// transaction committed. Resolve each new call against current membership;
    /// a single call never resends or follows a changed assignment.
    pub async fn forward_command(
        &self,
        agent: &str,
        envelope: &Envelope,
        bearer: &str,
        rpc_timeout: Duration,
    ) -> Result<(), PostgresAgentCommandError> {
        if !self.cluster.has_application_agent(agent) {
            return Err(PostgresAgentCommandError::Unassigned);
        }
        let assignment = self
            .cluster
            .assignments(256)
            .await?
            .into_iter()
            .find(|assignment| assignment.agent == agent && assignment.live)
            .ok_or(PostgresAgentCommandError::Unassigned)?;
        let destination = assignment
            .owner
            .ok_or(PostgresAgentCommandError::Unassigned)?;
        let route = self
            .routes
            .get(agent)
            .and_then(|routes| routes.iter().find(|route| route.destination == destination))
            .ok_or(PostgresAgentCommandError::Unrouted)?;
        let request = PostgresAgentCommand {
            namespace: self.cluster.namespace().to_owned(),
            destination,
            agent: assignment.agent,
            epoch: assignment.epoch,
            envelope: envelope.to_vec()?,
        };
        route
            .client
            .clone()
            .invoke(&request, bearer, rpc_timeout)
            .await?;
        Ok(())
    }
}

impl PostgresStartEndpoint {
    /// Registers a command handler for these named factories. Expose the
    /// contract through `GrpcBuilder::request` with a dedicated permission.
    /// The principal must identify a live incarnation in this namespace.
    ///
    /// Use the coordination database for `store`. The handler receives a
    /// transaction with the exact local generation fenced. Keep database
    /// work short and use this scope for every command effect.
    pub fn register_commands<F>(
        &self,
        runtime: &mut RuntimeBuilder,
        store: Store,
        handle: F,
    ) -> Result<(), RegistrationError>
    where
        F: for<'a> Fn(Lease, Envelope, &'a mut Scope<'static>) -> HandlerFuture<'a>
            + Send
            + Sync
            + 'static,
    {
        let (namespace, destination, routes) = (
            self.namespace.clone(),
            self.destination,
            self.routes.clone(),
        );
        let handle = Arc::new(handle);
        runtime.handle(move |request: Authenticated<PostgresAgentCommand>| {
            let command = request.message();
            let allowed = request.principal().tenant() == namespace
                && command.namespace == namespace
                && command.destination == destination;
            let sender = request.principal().subject().parse::<Uuid>();
            let route = routes.get(&command.agent).cloned();
            let (handle, store) = (handle.clone(), store.clone());
            async move {
                let (true, Some(route), Ok(sender)) = (allowed, route, sender) else {
                    return Err(PostgresAgentCommandRefused);
                };
                let command = request.message();
                let lease = route.command_lease(command.epoch)?;
                let envelope = Envelope::from_slice(&command.envelope, Default::default())
                    .map_err(|_| PostgresAgentCommandRefused)?;
                let mut scope = store
                    .begin()
                    .await
                    .map_err(|_| PostgresAgentCommandRefused)?;
                scope
                    .enforce_agent_command(&route.cluster, &lease, sender)
                    .await
                    .map_err(|_| PostgresAgentCommandRefused)?;
                route.command_lease(command.epoch)?;
                handle(lease, envelope, &mut scope)
                    .await
                    .map_err(|_| PostgresAgentCommandRefused)?;
                scope
                    .commit(Utc::now())
                    .await
                    .map_err(|_| PostgresAgentCommandRefused)
            }
        })?;
        Ok(())
    }
}

impl PostgresAgentStart {
    fn command_lease(&self, epoch: i64) -> Result<Lease, PostgresAgentCommandRefused> {
        self.active
            .borrow()
            .clone()
            .filter(|lease| lease.epoch() == epoch)
            .filter(|_| !*self.stop.borrow() && self.joined.borrow().is_none())
            .ok_or(PostgresAgentCommandRefused)
    }
}
