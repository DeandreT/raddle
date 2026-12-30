use std::{collections::BTreeMap, time::Duration};

use raddle::{Event, wire::WireMessage};
use raddle_host::HostHandle;
use raddle_messaging::{BusError, LocalBroadcast, MessageBus, MessageContext};
use uuid::Uuid;

use super::{PostgresBroadcastError, PostgresBroadcastReport, PostgresNodeInbox};
use crate::GrpcClient;

/// Explicit node-control routes for the sending Balanced host.
pub struct PostgresNodeRoutes<'a> {
    /// The sending host's local node-control inbox.
    pub inbox: &'a PostgresNodeInbox,
    /// Authenticated routes keyed by live peer incarnation.
    pub peers: &'a BTreeMap<Uuid, GrpcClient>,
    /// Credential representing the sending member.
    pub bearer: &'a str,
    /// Deadline for each control RPC.
    pub rpc_timeout: Duration,
}

/// Admission outcome for the path selected by the host.
#[derive(Debug)]
#[non_exhaustive]
pub enum NodeBroadcast<E> {
    /// Configured local admission or inline typed subscriber results.
    Local(LocalBroadcast<E>),
    /// Nondurable node-control admissions, not peer handler completions.
    Cluster(PostgresBroadcastReport),
}

/// Failure validating or dispatching the requested broadcast.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum NodeBroadcastError {
    /// Invalid mode, invalid event or local admission failure.
    #[error(transparent)]
    Bus(#[from] BusError),
    /// Failure using the configured PostgreSQL node-control path.
    #[error(transparent)]
    Postgres(#[from] PostgresBroadcastError),
}

/// Broadcasts one prepared event using the host's mode. Balanced hosts with
/// configured node-control routes admit on self and at each live serving peer.
/// Without that configuration, or in Solo or either serverless mode, delivery
/// stays local. ServerlessWithOutbox registers configured local deliveries for
/// the explicit durability pass. Ordinary remote publication routes are never used.
/// Mediator-only hosts, incompatible buses and other host modes are refused.
///
/// Call from [`raddle_messaging::scoped::ScopedHandler::after_commit`] when the
/// event depends on a transaction. Peer requests send the prepared envelope
/// unchanged and rely on the existing node-control authentication; application
/// headers are not trusted origin. Configured local routes retain the supplied
/// context and trusted origin.
/// This does not add durable retry to the peer path.
pub async fn broadcast_to_nodes<M: Event + WireMessage>(
    bus: &MessageBus,
    host: &HostHandle,
    context: MessageContext,
    routes: Option<PostgresNodeRoutes<'_>>,
) -> Result<NodeBroadcast<M::Error>, NodeBroadcastError> {
    let mode = host.mode();
    bus.check_node_broadcast_mode(mode)?;
    if mode.starts_cluster_services()
        && let Some(routes) = routes
    {
        let envelope = context.envelope();
        envelope.require_legacy_dispatch().map_err(BusError::from)?;
        envelope.decode::<M>().map_err(BusError::from)?;
        let report = routes
            .inbox
            .broadcast(envelope, routes.peers, routes.bearer, routes.rpc_timeout)
            .await?;
        return Ok(NodeBroadcast::Cluster(report));
    }
    Ok(NodeBroadcast::Local(
        bus.broadcast_local_context::<M>(context).await?,
    ))
}
