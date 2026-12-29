use std::collections::BTreeMap;
use std::sync::Arc;

use raddle::transport::Transport;
use raddle::wire::WireMessage;
use raddle::{Request, RuntimeBuilder};
use raddle_host::{Host, HostError, PostgresAgentStart, RestartPolicy, ServiceFailure};
use raddle_postgres::cluster::{LEADER_AGENT, Lease};
use raddle_rabbitmq::{Connection, SystemQueue};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{BusError, RabbitHostError, RemoteResponder, TrustedOrigin};

/// A fenced start request for a named agent on an explicitly addressed node.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RabbitAgentStart {
    namespace: String,
    destination: Uuid,
    agent: String,
    leader_epoch: i64,
}

/// Result of forwarding a named start to its registered Host factory.
#[derive(Debug, Serialize, Deserialize)]
pub struct RabbitAgentStarted {
    /// The committed assignment was queued. Factory readiness is separate.
    pub queued: bool,
}

/// The request failed the node, agent or current leadership checks.
#[derive(Debug, thiserror::Error)]
#[error("RabbitMQ agent start refused")]
pub struct RabbitAgentStartRefused;

impl WireMessage for RabbitAgentStart {
    const NAME: &'static str = "raddle.rabbitmq-agent.start";
    const VERSION: u32 = 1;
}

impl WireMessage for RabbitAgentStarted {
    const NAME: &'static str = "raddle.rabbitmq-agent.started";
    const VERSION: u32 = 1;
}

impl Request for RabbitAgentStart {
    type Reply = RabbitAgentStarted;
    type Error = RabbitAgentStartRefused;
}

impl RabbitAgentStart {
    /// Builds a request for [`crate::MessageBus::invoke`] from a leadership lease.
    /// The destination rechecks the leader epoch using a separately trusted
    /// identity; merely possessing the command does not establish authority.
    pub fn new(leadership: &Lease, destination: Uuid, agent: &str) -> Result<Self, BusError> {
        if leadership.agent() != LEADER_AGENT
            || destination.is_nil()
            || agent == LEADER_AGENT
            || agent.is_empty()
            || agent.len() > 500
            || !agent.bytes().all(|byte| byte.is_ascii_graphic())
        {
            return Err(BusError::Invalid("invalid RabbitMQ agent start"));
        }
        Ok(Self {
            namespace: leadership.namespace().into(),
            destination,
            agent: agent.into(),
            leader_epoch: leadership.epoch(),
        })
    }

    /// Serves real PostgreSQL agent starts on this Balanced Host's control
    /// queue. Give the broker identity that can address this queue only to the
    /// bound leader incarnation. `leader.tenant()` must be the PostgreSQL
    /// namespace and `leader.source()` its authenticated incarnation UUID.
    ///
    /// The reply publisher and allowlist are explicit, so a request cannot
    /// open a new destination. The Host's existing start route owns the
    /// PostgreSQL fencing and factory queue.
    pub fn attach<T: Transport + 'static>(
        host: &mut Host,
        name: &str,
        connection: Connection,
        routes: impl IntoIterator<Item = PostgresAgentStart>,
        replies: T,
        reply_endpoints: impl IntoIterator<Item = String>,
        leader: TrustedOrigin,
    ) -> Result<(), RabbitHostError> {
        if !host.mode().starts_cluster_services() {
            return Err(HostError::ModeDisallows {
                mode: host.mode(),
                service_kind: "cluster",
            }
            .into());
        }
        let leader_id = leader
            .source()
            .parse::<Uuid>()
            .map_err(|_| BusError::Invalid("invalid RabbitMQ leader identity"))?;
        let mut configured = BTreeMap::new();
        let mut routes = routes.into_iter();
        let Some(first) = routes.next() else {
            return Err(BusError::Invalid("no RabbitMQ agent routes").into());
        };
        let destination = first.destination();
        let namespace = leader.tenant().to_owned();
        for route in std::iter::once(first).chain(routes) {
            if configured.len() >= 256
                || route.namespace() != namespace
                || route.destination() != destination
                || configured.insert(route.agent().to_owned(), route).is_some()
            {
                return Err(BusError::Invalid("invalid RabbitMQ agent routes").into());
            }
        }

        let configured = Arc::new(configured);
        let mut runtime = RuntimeBuilder::default();
        runtime
            .handle(move |command: Self| {
                let route = configured.get(&command.agent).cloned();
                let in_scope = command.namespace == namespace && command.destination == destination;
                async move {
                    let (true, Some(route)) = (in_scope, route) else {
                        return Err(RabbitAgentStartRefused);
                    };
                    let queued = route
                        .request_from(leader_id, command.leader_epoch)
                        .await
                        .map_err(|_| RabbitAgentStartRefused)?;
                    Ok(RabbitAgentStarted { queued })
                }
            })
            .map_err(|_| BusError::Invalid("could not register RabbitMQ start handler"))?;
        let mut responder = RemoteResponder::new(replies, runtime.build(), reply_endpoints)?;
        responder.handle::<Self>()?;
        let responder = Arc::new(responder);
        host.external_service(name, RestartPolicy::NEVER, move |context| {
            let responder = Arc::clone(&responder);
            let connection = connection.clone();
            let origin = leader.clone();
            async move {
                let inbox = connection
                    .system_receiver(SystemQueue::Control(&destination.to_string()), 1)
                    .await
                    .map_err(|_| ServiceFailure::Permanent)?;
                responder
                    .run_rabbitmq(inbox.receiver, origin, context)
                    .await
            }
        })?;
        Ok(())
    }
}
