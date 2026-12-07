use std::{future::Future, sync::Arc};

use raddle_postgres::cluster::{Cluster, ClusterError, LEADER_AGENT, Lease, Node};
use tokio::sync::{Mutex, oneshot};

use crate::{Host, HostError, RestartPolicy, ServiceContext, ServiceFailure};

/// An application-configured route to one named factory on one registered host.
/// Clones target the same factory and share its single-command mailbox.
#[derive(Clone)]
pub struct PostgresAgentStart {
    cluster: Cluster,
    destination: Node,
    agent: String,
    start: Arc<Mutex<Option<oneshot::Sender<Lease>>>>,
}

impl PostgresAgentStart {
    /// Registered cluster namespace for this factory.
    pub fn namespace(&self) -> &str {
        self.destination.namespace()
    }

    /// Owning node incarnation for this factory.
    #[cfg(feature = "postgres-agent-remote")]
    pub fn destination(&self) -> uuid::Uuid {
        self.destination.instance()
    }

    /// Registered ordinary agent name.
    pub fn agent(&self) -> &str {
        &self.agent
    }

    pub(super) fn placement_target(&self) -> (&str, &Node) {
        (&self.agent, &self.destination)
    }

    /// Claims the assignment for this route and queues its registered factory.
    ///
    /// `true` means queued, not ready. `false` means the route is busy or
    /// closed, or the name is already allocated or held. A delayed request
    /// cannot claim under superseded leadership. Once committed, the agent's
    /// own lease governs startup even if the issuing leader steps down.
    pub async fn request(&self, leadership: &Lease) -> Result<bool, ClusterError> {
        self.request_with(self.cluster.acquire_for_start(
            leadership,
            &self.destination,
            &self.agent,
        ))
        .await
    }

    /// Requests a start using the caller's authenticated member and fence.
    /// The adapter must authenticate the caller in this namespace and verify
    /// that the request addresses this registration. Success means queued.
    #[cfg(feature = "postgres-agent-remote")]
    pub async fn request_from(
        &self,
        authenticated_leader: uuid::Uuid,
        leader_epoch: i64,
    ) -> Result<bool, ClusterError> {
        self.request_with(self.cluster.acquire_for_start_from(
            authenticated_leader,
            leader_epoch,
            &self.destination,
            &self.agent,
        ))
        .await
    }

    async fn request_with(
        &self,
        claim: impl Future<Output = Result<Option<Lease>, ClusterError>>,
    ) -> Result<bool, ClusterError> {
        // Reserve first so a full or closed route cannot claim a lease.
        let Ok(mut start) = self.start.try_lock() else {
            return Ok(false);
        };
        if start.as_ref().is_none_or(oneshot::Sender::is_closed) {
            return Ok(false);
        }
        let Some(lease) = claim.await? else {
            return Ok(false);
        };
        let Some(send) = start.take() else {
            return Ok(false);
        };
        if let Err(lease) = send.send(lease) {
            self.cluster.release(&lease).await?;
            return Ok(false);
        }
        Ok(true)
    }
}

impl Host {
    /// Registers an initially idle ordinary agent factory for explicitly
    /// addressed start requests. The factory runs once; after it exits the
    /// application must create a new registration. Heartbeats, renewals and
    /// node selection are application-owned.
    pub fn postgres_startable_agent<F, Fut>(
        &mut self,
        cluster: Cluster,
        destination: Node,
        agent: &str,
        factory: F,
    ) -> Result<PostgresAgentStart, HostError>
    where
        F: Fn(ServiceContext, Lease) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), ServiceFailure>> + Send + 'static,
    {
        if agent == LEADER_AGENT {
            return Err(HostError::Invalid("leadership is not an application agent"));
        }
        let (start, request) = oneshot::channel::<Lease>();
        let request = Arc::new(Mutex::new(Some(request)));
        let factory = Arc::new(factory);
        let run_cluster = cluster.clone();
        self.cluster_service(agent, RestartPolicy::NEVER, move |mut context| {
            let (cluster, request, factory) =
                (run_cluster.clone(), request.clone(), factory.clone());
            async move {
                let Some(mut request) = request.lock().await.take() else {
                    return Ok(());
                };
                let lease = tokio::select! {
                    biased;
                    _ = context.cancelled() => {
                        request.close();
                        if let Ok(lease) = request.try_recv() {
                            let _ = cluster.release(&lease).await;
                        }
                        return Ok(());
                    }
                    lease = &mut request => lease,
                };
                let Ok(lease) = lease else {
                    return Ok(());
                };
                match cluster.renew(&lease).await {
                    Ok(()) if !*context.shutdown().borrow() => factory(context, lease).await,
                    Ok(()) => {
                        let _ = cluster.release(&lease).await;
                        Ok(())
                    }
                    Err(ClusterError::StaleLease) => Ok(()),
                    Err(ClusterError::Database(_) | ClusterError::Timeout) => {
                        Err(ServiceFailure::Transient)
                    }
                    Err(_) => Err(ServiceFailure::Permanent),
                }
            }
        })?;
        Ok(PostgresAgentStart {
            cluster,
            destination,
            agent: agent.into(),
            start: Arc::new(Mutex::new(Some(start))),
        })
    }
}
