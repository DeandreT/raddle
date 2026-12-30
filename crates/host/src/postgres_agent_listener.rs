use std::future::Future;

use raddle_postgres::cluster::{Cluster, ClusterError, Lease, Node};
use tokio::sync::watch;

use crate::{Host, HostError, PostgresAgentStart, ServiceContext, ServiceFailure};

/// An exclusively attached provider input, before intake begins.
///
/// The provider must keep its fence effective through admitted work and native
/// settlement or withdrawal. PostgreSQL assignment expiry alone cannot fence
/// another provider's receiver or ACK, and even an ACK fence does not protect
/// external handler effects.
pub trait PostgresAgentListener: Send + Sized + 'static {
    /// Enables intake under the acquired provider fence. Stop accepting input
    /// on shutdown or fence loss, including an already signalled shutdown on
    /// entry. Do not detach admitted work; join it or retain it for
    /// [`Self::withdraw`] to join.
    fn run(
        &mut self,
        stopping: watch::Receiver<bool>,
    ) -> impl Future<Output = Result<(), ServiceFailure>> + Send;

    /// Finish any remaining drain or withdrawal and confirm the receive
    /// session is closed. Return an error if that cannot be confirmed. The
    /// host calls this even when intake never began or `run` returned an error.
    fn withdraw(self) -> impl Future<Output = Result<(), ServiceFailure>> + Send;
}

impl Host {
    /// Registers a named, startable listener using the ordinary agent lease
    /// and joined placement path. A successful [`PostgresAgentStart::request`]
    /// means START was queued. The service becomes ready only after `attach`
    /// returns an exclusively attached input and the exact SQL lease is
    /// rechecked.
    ///
    /// `attach` must acquire the provider fence for this input before returning
    /// success, without starting intake. It can observe the stop receiver
    /// during acquisition. It must refuse attachment if a previous receiver
    /// may still be active and neither a provider fence nor independently
    /// confirmed withdrawal excludes it. An unsuccessful attachment must not
    /// leave intake enabled. Heartbeats and renewal during operation remain
    /// application-owned, as with [`Self::postgres_startable_agent`].
    ///
    /// Cooperative relocation reuses the ordinary stop and task join. It can
    /// transfer only after the source confirms withdrawal and the host joins
    /// successfully. Aborted tasks and unconfirmed withdrawal are not a broker
    /// failover receipt; every attachment must independently enforce the fence.
    pub fn postgres_startable_listener<F, Fut, L>(
        &mut self,
        cluster: Cluster,
        destination: Node,
        agent: &str,
        attach: F,
    ) -> Result<PostgresAgentStart, HostError>
    where
        F: Fn(Lease, watch::Receiver<bool>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<L, ServiceFailure>> + Send + 'static,
        L: PostgresAgentListener,
    {
        let authority = cluster.clone();
        let mut route =
            self.postgres_startable_agent(cluster, destination, agent, move |context, lease| {
                let attaching = attach(lease.clone(), context.shutdown());
                run_listener(context, authority.clone(), lease, attaching)
            })?;
        route.listener = true;
        Ok(route)
    }
}

async fn run_listener<L: PostgresAgentListener>(
    mut context: ServiceContext,
    cluster: Cluster,
    lease: Lease,
    attaching: impl Future<Output = Result<L, ServiceFailure>>,
) -> Result<(), ServiceFailure> {
    let mut listener = attaching.await?;
    let intake = match cluster.renew(&lease).await {
        Ok(()) if !*context.shutdown().borrow() => {
            context.set_ready(true);
            let running = listener.run(context.shutdown());
            tokio::pin!(running);
            tokio::select! {
                biased;
                _ = context.cancelled() => {
                    context.begin_withdrawal();
                    running.await
                }
                result = &mut running => result,
            }
        }
        Ok(()) | Err(ClusterError::StaleLease) => Ok(()),
        Err(ClusterError::Database(_) | ClusterError::Timeout) => Err(ServiceFailure::Transient),
        Err(_) => Err(ServiceFailure::Permanent),
    };
    context.begin_withdrawal();
    listener.withdraw().await?;
    intake
}
