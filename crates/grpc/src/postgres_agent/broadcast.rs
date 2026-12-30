use std::{collections::BTreeMap, future::Future, sync::Arc, time::Duration};

use raddle::{
    RegistrationError, Request, RuntimeBuilder,
    wire::{Envelope, WireError, WireMessage},
};
use raddle_host::{Host, HostError, RestartPolicy, ServiceFailure};
use raddle_postgres::cluster::{Cluster, ClusterError, MemberMode, Node};
use serde::{Deserialize, Serialize};
use tokio::{
    sync::{Mutex, mpsc},
    task::JoinSet,
};
use uuid::Uuid;

use crate::{Authenticated, GrpcClient};

#[cfg(feature = "messaging")]
mod messaging;
#[cfg(feature = "messaging")]
pub use messaging::{NodeBroadcast, NodeBroadcastError, PostgresNodeRoutes, broadcast_to_nodes};

/// Enqueues one envelope on an authenticated, configured node-control endpoint.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PostgresNodeBroadcast {
    namespace: String,
    destination: Uuid,
    envelope: Vec<u8>,
}

impl WireMessage for PostgresNodeBroadcast {
    const NAME: &'static str = "raddle.postgres-node.broadcast";
    const VERSION: u32 = 1;
}

impl Request for PostgresNodeBroadcast {
    type Reply = ();
    type Error = PostgresBroadcastRefused;
}

/// The recipient did not confirm admission.
#[derive(Debug, thiserror::Error)]
#[error("PostgreSQL node broadcast not admitted")]
pub struct PostgresBroadcastRefused;

/// A broadcast failed before it could dispatch to members.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PostgresBroadcastError {
    /// Membership could not be read, or the local node has left.
    #[error(transparent)]
    Cluster(#[from] ClusterError),
    /// The envelope could not be encoded.
    #[error(transparent)]
    Wire(#[from] WireError),
    /// The authentication input or RPC timeout is invalid.
    #[error("invalid PostgreSQL node broadcast configuration")]
    Invalid,
}

/// One nondurable broadcast's admission results. No entry implies that a
/// handler finished. An unconfirmed reply is not permission to resend.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct PostgresBroadcastReport {
    /// Nodes that confirmed admission, including the local node.
    pub queued: Vec<Uuid>,
    /// Live membership observed without a configured route.
    pub unrouted: Vec<Uuid>,
    /// A configured receiver did not confirm admission.
    pub unconfirmed: Vec<Uuid>,
}

/// An explicitly configured local node-control inbox.
#[derive(Clone)]
pub struct PostgresNodeInbox {
    cluster: Cluster,
    member: Node,
    incoming: mpsc::Sender<Envelope>,
}

impl PostgresNodeInbox {
    /// Registers an authenticated endpoint. Give this contract a dedicated
    /// gRPC permission, with the namespace as tenant and incarnation as subject.
    pub fn register(&self, runtime: &mut RuntimeBuilder) -> Result<(), RegistrationError> {
        let inbox = self.clone();
        runtime.handle_system(move |request: Authenticated<PostgresNodeBroadcast>| {
            let inbox = inbox.clone();
            async move {
                let sender = request.principal().subject().parse::<Uuid>();
                let message = request.message();
                let namespace = inbox.cluster.namespace();
                if request.principal().tenant() != namespace
                    || message.namespace != namespace
                    || message.destination != inbox.member.instance()
                {
                    return Err(PostgresBroadcastRefused);
                }
                let sender = sender.map_err(|_| PostgresBroadcastRefused)?;
                let members = inbox
                    .cluster
                    .members(1024)
                    .await
                    .map_err(|_| PostgresBroadcastRefused)?;
                let is_serving = |instance| {
                    members.iter().any(|member| {
                        member.instance == instance && member.mode == MemberMode::Serving
                    })
                };
                if !is_serving(sender) || !is_serving(message.destination) {
                    return Err(PostgresBroadcastRefused);
                }
                let envelope = Envelope::from_slice(&message.envelope, Default::default())
                    .map_err(|_| PostgresBroadcastRefused)?;
                inbox
                    .incoming
                    .try_send(envelope)
                    .map_err(|_| PostgresBroadcastRefused)
            }
        })?;
        Ok(())
    }

    /// Enqueues a volatile message locally and at each live, serving, configured
    /// peer at most once for this call. No normal publication routing or automatic
    /// retry is involved. The configured channels must authenticate their peers.
    pub async fn broadcast(
        &self,
        envelope: &Envelope,
        peers: &BTreeMap<Uuid, GrpcClient>,
        bearer: &str,
        rpc_timeout: Duration,
    ) -> Result<PostgresBroadcastReport, PostgresBroadcastError> {
        if bearer.is_empty()
            || bearer.len() > 4096
            || !bearer.bytes().all(|b| b.is_ascii_graphic())
            || !(Duration::from_millis(1)..=Duration::from_secs(120)).contains(&rpc_timeout)
        {
            return Err(PostgresBroadcastError::Invalid);
        }
        let mut members = self.cluster.members(1024).await?;
        members.retain(|member| member.mode == MemberMode::Serving);
        let local = self.member.instance();
        if !members.iter().any(|member| member.instance == local) {
            return Err(ClusterError::DeadMember.into());
        }
        let bytes: Arc<[u8]> = envelope.to_vec()?.into();
        let mut report = PostgresBroadcastReport::default();
        report.admission(local, self.incoming.try_send(envelope.clone()).is_ok());
        let bearer: Arc<str> = bearer.into();
        let namespace: Arc<str> = self.cluster.namespace().into();
        let mut routes = Vec::new();
        for member in members
            .into_iter()
            .filter(|member| member.instance != local)
        {
            let destination = member.instance;
            let Some(client) = peers.get(&destination) else {
                report.unrouted.push(destination);
                continue;
            };
            routes.push((destination, client));
        }
        for batch in routes.chunks(16) {
            let mut pending = JoinSet::new();
            for &(destination, client) in batch {
                let mut client = client.clone();
                let (bytes, bearer, namespace) = (bytes.clone(), bearer.clone(), namespace.clone());
                pending.spawn(async move {
                    let message = PostgresNodeBroadcast {
                        namespace: namespace.to_string(),
                        destination,
                        envelope: bytes.to_vec(),
                    };
                    let admitted = client.invoke(&message, &bearer, rpc_timeout).await.is_ok();
                    (destination, admitted)
                });
            }
            while let Some(result) = pending.join_next().await {
                let (destination, admitted) =
                    result.map_err(|_| PostgresBroadcastError::Invalid)?;
                report.admission(destination, admitted);
            }
        }
        Ok(report)
    }
}

impl PostgresBroadcastReport {
    fn admission(&mut self, destination: Uuid, admitted: bool) {
        if admitted {
            self.queued.push(destination);
        } else {
            self.unconfirmed.push(destination);
        }
    }
}

impl PostgresNodeInbox {
    /// Attaches a bounded node-control inbox to the host. Accepted work drains
    /// during cooperative shutdown; the host's normal grace still bounds it.
    pub fn attach<F, Fut>(
        host: &mut Host,
        cluster: Cluster,
        member: Node,
        capacity: usize,
        handler: F,
    ) -> Result<PostgresNodeInbox, HostError>
    where
        F: Fn(Envelope) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), ServiceFailure>> + Send + 'static,
    {
        if member.namespace() != cluster.namespace() {
            return Err(HostError::Invalid(
                "node inbox belongs to another namespace",
            ));
        }
        if member.mode() != MemberMode::Serving {
            return Err(HostError::Invalid("node inbox requires a serving member"));
        }
        if !(1..=256).contains(&capacity) {
            return Err(HostError::Invalid("invalid node inbox capacity"));
        }
        let (incoming, receiver) = mpsc::channel(capacity);
        let receiver = Arc::new(Mutex::new(Some(receiver)));
        let handler = Arc::new(handler);
        host.cluster_service(
            "postgres-node-inbox",
            RestartPolicy::NEVER,
            move |mut context| {
                let (receiver, handler) = (receiver.clone(), handler.clone());
                async move {
                    let mut receiver = receiver
                        .lock()
                        .await
                        .take()
                        .ok_or(ServiceFailure::Permanent)?;
                    context.set_ready(true);
                    loop {
                        tokio::select! {
                            biased;
                            () = context.cancelled() => {
                                receiver.close();
                                break;
                            }
                            message = receiver.recv() => {
                                let Some(message) = message else { return Ok(()); };
                                handler(message).await?;
                            }
                        }
                    }
                    while let Some(message) = receiver.recv().await {
                        handler(message).await?;
                    }
                    Ok(())
                }
            },
        )?;
        Ok(PostgresNodeInbox {
            cluster,
            member,
            incoming,
        })
    }
}
