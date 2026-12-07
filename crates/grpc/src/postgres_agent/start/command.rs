use std::{sync::Arc, time::Duration};

use chrono::Utc;
use raddle::{
    RegistrationError, Request, RuntimeBuilder,
    wire::{Envelope, WireError, WireMessage},
};
use raddle_postgres::{
    HandlerFuture, Scope, Store,
    cluster::{Cluster, ClusterError, Lease},
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{PostgresStartEndpoint, RemotePostgresAgent};
use crate::{Authenticated, ClientError};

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
    /// The active incarnation has no configured command route.
    #[error("no command route for active agent owner")]
    Unrouted,
    /// The owner did not confirm the command. Its outcome may be unknown.
    #[error(transparent)]
    Unconfirmed(#[from] ClientError),
}

/// Forwards one command to the live owner through its configured route.
/// Success confirms SQL commit. One call neither resends nor follows a move.
pub async fn forward_postgres_agent_command(
    cluster: &Cluster,
    routes: &[RemotePostgresAgent],
    agent: &str,
    envelope: &Envelope,
    bearer: &str,
    timeout: Duration,
) -> Result<(), PostgresAgentCommandError> {
    if !cluster.has_application_agent(agent) {
        return Err(PostgresAgentCommandError::Unassigned);
    }
    let assignment = cluster
        .assignments(256)
        .await?
        .into_iter()
        .find(|assignment| assignment.agent == agent && assignment.live)
        .ok_or(PostgresAgentCommandError::Unassigned)?;
    let destination = assignment
        .owner
        .ok_or(PostgresAgentCommandError::Unassigned)?;
    let route = routes
        .iter()
        .find(|route| route.owner == destination && route.agent == agent)
        .ok_or(PostgresAgentCommandError::Unrouted)?;
    let request = PostgresAgentCommand {
        namespace: cluster.namespace().to_owned(),
        destination,
        agent: assignment.agent,
        epoch: assignment.epoch,
        envelope: envelope.to_vec()?,
    };
    route
        .client
        .clone()
        .invoke(&request, bearer, timeout)
        .await?;
    Ok(())
}

impl PostgresStartEndpoint {
    /// Registers a command handler for these named factories. Give the request
    /// its own gRPC permission and authenticate tenant as namespace and subject
    /// as a live member UUID. Use the coordination database for `store` and
    /// perform command effects through the fenced scope.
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
        runtime.handle_system(move |request: Authenticated<PostgresAgentCommand>| {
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
                let (cluster, lease) = route
                    .running_command_lease(command.epoch)
                    .ok_or(PostgresAgentCommandRefused)?;
                let envelope = Envelope::from_slice(&command.envelope, Default::default())
                    .map_err(|_| PostgresAgentCommandRefused)?;
                let mut scope = store
                    .begin()
                    .await
                    .map_err(|_| PostgresAgentCommandRefused)?;
                scope
                    .enforce_agent_command(&cluster, &lease, sender)
                    .await
                    .map_err(|_| PostgresAgentCommandRefused)?;
                route
                    .running_command_lease(command.epoch)
                    .ok_or(PostgresAgentCommandRefused)?;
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
