use std::{collections::BTreeMap, time::Duration};

use raddle::{RegistrationError, Request, RuntimeBuilder, wire::WireMessage};
use raddle_host::{HostError, PostgresAgentStart};
use raddle_postgres::cluster::{LEADER_AGENT, Lease};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::RemotePostgresAgent;
use crate::{Authenticated, ClientError};

pub(super) mod command;

/// Requests START for an explicitly registered factory on one node incarnation.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StartPostgresAgent {
    namespace: String,
    destination: Uuid,
    agent: String,
    leader_epoch: i64,
}

impl WireMessage for StartPostgresAgent {
    const NAME: &'static str = "raddle.postgres-agent.start";
    const VERSION: u32 = 1;
}

impl Request for StartPostgresAgent {
    type Reply = bool;
    type Error = StartRequestRefused;
}

/// The addressed start was refused before it could be confirmed.
#[derive(Debug, thiserror::Error)]
#[error("registered PostgreSQL agent start refused")]
pub struct StartRequestRefused;

/// An explicit allowlist of startable factories on one node incarnation.
pub struct PostgresStartEndpoint {
    namespace: String,
    destination: Uuid,
    routes: BTreeMap<String, PostgresAgentStart>,
}

impl PostgresStartEndpoint {
    /// Registers distinct names from the same cluster and destination.
    pub fn new(starts: Vec<PostgresAgentStart>) -> Result<Self, HostError> {
        let first = starts.first().ok_or(HostError::Invalid(
            "a start endpoint needs a registered factory",
        ))?;
        let namespace = first.namespace().to_owned();
        let destination = first.destination();
        let mut routes = BTreeMap::new();
        for start in starts {
            if start.namespace() != namespace
                || start.destination() != destination
                || routes.insert(start.agent().to_owned(), start).is_some()
            {
                return Err(HostError::Invalid(
                    "start registrations must name distinct agents on one member",
                ));
            }
        }
        Ok(Self {
            namespace,
            destination,
            routes,
        })
    }

    /// Registers the typed START handler. Expose it with
    /// [`crate::GrpcBuilder::request`] and a dedicated permission. The
    /// authenticator must bind the tenant and subject to the registered
    /// namespace and node UUID; the wire body never supplies the issuer.
    pub fn register_start(self, runtime: &mut RuntimeBuilder) -> Result<(), RegistrationError> {
        runtime.handle_system(move |request: Authenticated<StartPostgresAgent>| {
            let target = request.message();
            let leader = request.principal().subject().parse::<Uuid>();
            let allowed = request.principal().tenant() == self.namespace
                && target.namespace == self.namespace
                && target.destination == self.destination;
            let route = self.routes.get(&target.agent).cloned();
            let epoch = target.leader_epoch;
            async move {
                let (true, Some(route), Ok(leader)) = (allowed, route, leader) else {
                    return Err(StartRequestRefused);
                };
                route
                    .request_from(leader, epoch)
                    .await
                    .map_err(|_| StartRequestRefused)
            }
        })?;
        Ok(())
    }
}

impl RemotePostgresAgent {
    /// Requests START on the configured node. `true` confirms a committed
    /// claim queued the factory; wait for readiness separately. A lost RPC
    /// reply leaves the result unknown. Repeating it may return `false` after
    /// the earlier call queued the factory.
    pub async fn start(
        &mut self,
        namespace: &str,
        leadership: &Lease,
        bearer: &str,
        timeout: Duration,
    ) -> Result<bool, ClientError> {
        if leadership.agent() != LEADER_AGENT || leadership.namespace() != namespace {
            return Err(ClientError::InvalidInput);
        }
        self.client
            .invoke(
                &StartPostgresAgent {
                    namespace: namespace.to_owned(),
                    destination: self.owner,
                    agent: self.agent.clone(),
                    leader_epoch: leadership.epoch(),
                },
                bearer,
                timeout,
            )
            .await
    }
}
