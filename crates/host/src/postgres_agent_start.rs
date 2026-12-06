use std::{future::Future, sync::Arc};

use raddle_postgres::cluster::{Cluster, ClusterError, LEADER_AGENT, Lease, Node};
#[cfg(feature = "postgres-agent-grpc")]
use tokio::sync::watch;
use tokio::sync::{Mutex, oneshot};

#[cfg(feature = "postgres-agent-grpc")]
use crate::host::ServiceControl;
use crate::{Host, HostError, RestartPolicy, ServiceContext, ServiceFailure};

/// An application-configured route to one named factory on one registered host.
/// Clones target the same factory and share its single-command mailbox.
#[derive(Clone)]
pub struct PostgresAgentStart {
    pub(crate) cluster: Cluster,
    pub(crate) destination: Node,
    pub(crate) agent: String,
    start: Arc<Mutex<Option<oneshot::Sender<Lease>>>>,
    #[cfg(feature = "postgres-agent-grpc")]
    pub(crate) active: watch::Receiver<Option<Lease>>,
    #[cfg(feature = "postgres-agent-grpc")]
    pub(crate) stop: watch::Sender<bool>,
    #[cfg(feature = "postgres-agent-grpc")]
    pub(crate) joined: watch::Receiver<Option<Result<(), ServiceFailure>>>,
}

impl PostgresAgentStart {
    /// Claims the assignment for this route and queues its registered factory.
    ///
    /// `true` means queued, not ready. `false` means the route is busy or
    /// closed, or the name is already allocated or held. A delayed request
    /// cannot claim under superseded leadership. Once committed, the agent's
    /// own lease governs startup even if the issuing leader steps down.
    pub async fn request(&self, leadership: &Lease) -> Result<bool, ClusterError> {
        self.queue(
            self.cluster
                .acquire_for_start(leadership, &self.destination, &self.agent),
        )
        .await
    }

    pub(crate) async fn queue(
        &self,
        acquire: impl Future<Output = Result<Option<Lease>, ClusterError>>,
    ) -> Result<bool, ClusterError> {
        // Reserve first so a full or closed route cannot claim a lease.
        let Ok(mut start) = self.start.try_lock() else {
            return Ok(false);
        };
        if start.as_ref().is_none_or(oneshot::Sender::is_closed) {
            return Ok(false);
        }
        let Some(lease) = acquire.await? else {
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

    #[cfg(feature = "postgres-agent-grpc")]
    pub(crate) fn available(&self) -> bool {
        self.start
            .try_lock()
            .is_ok_and(|start| start.as_ref().is_some_and(|sender| !sender.is_closed()))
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
        #[cfg(feature = "postgres-agent-grpc")]
        let (stop, _) = watch::channel(false);
        #[cfg(feature = "postgres-agent-grpc")]
        let (outcome, joined) = watch::channel(None);
        #[cfg(feature = "postgres-agent-grpc")]
        let (issued, active) = watch::channel(None);
        #[cfg(feature = "postgres-agent-grpc")]
        let control = Some(ServiceControl {
            stop: stop.clone(),
            joined: outcome,
        });
        #[cfg(not(feature = "postgres-agent-grpc"))]
        let control = None;
        self.add_service(
            agent,
            RestartPolicy::NEVER,
            move |mut context| {
                let (cluster, request, factory) =
                    (run_cluster.clone(), request.clone(), factory.clone());
                #[cfg(feature = "postgres-agent-grpc")]
                let issued = issued.clone();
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
                        Ok(()) if !*context.shutdown().borrow() => {
                            #[cfg(feature = "postgres-agent-grpc")]
                            issued.send_replace(Some(lease.clone()));
                            factory(context, lease).await
                        }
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
            },
            control,
        )?;
        Ok(PostgresAgentStart {
            cluster,
            destination,
            agent: agent.into(),
            start: Arc::new(Mutex::new(Some(start))),
            #[cfg(feature = "postgres-agent-grpc")]
            active,
            #[cfg(feature = "postgres-agent-grpc")]
            stop,
            #[cfg(feature = "postgres-agent-grpc")]
            joined,
        })
    }
}
