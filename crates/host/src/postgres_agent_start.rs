use std::{
    future::Future,
    sync::{Arc, OnceLock, Weak},
    time::Duration,
};

use raddle_postgres::Store;
use raddle_postgres::cluster::{Cluster, ClusterError, LEADER_AGENT, Lease, MemberMode, Node};
use raddle_postgres::events::{AssignedProjectionView, ProjectionVersion};
use tokio::sync::OwnedMutexGuard;
use tokio::sync::{Mutex, oneshot, watch};

use crate::host::ServiceControl;
use crate::{
    Host, HostError, PostgresAgentHandle, PostgresAgentStopError, RestartPolicy, RuntimeMode,
    ServiceContext, ServiceFailure,
};

/// An application-configured route to one named factory on one registered host.
/// Clones target the same factory and share its single-command mailbox.
#[derive(Clone)]
pub struct PostgresAgentStart {
    cluster: Cluster,
    destination: Node,
    agent: String,
    start: Arc<Mutex<Option<oneshot::Sender<Lease>>>>,
    active: watch::Receiver<Option<PostgresAgentHandle>>,
    pub(super) listener: bool,
    pub(super) timer_skips: Option<Weak<OnceLock<watch::Sender<u64>>>>,
}

/// A cumulative count for one timer registration, shared across START handle clones.
#[derive(Clone)]
pub struct PostgresTimerSkips(watch::Receiver<u64>);

impl PostgresTimerSkips {
    /// Last observed total, retained after the timer stops.
    pub fn count(&self) -> u64 {
        *self.0.borrow()
    }

    /// Waits for an updated total. Updates may coalesce. Returns `None` after
    /// the registration closes and all changes have been observed.
    pub async fn changed(&mut self) -> Option<u64> {
        self.0.changed().await.ok()?;
        Some(*self.0.borrow_and_update())
    }
}

pub(super) struct ReservedStart(OwnedMutexGuard<Option<oneshot::Sender<Lease>>>);

impl ReservedStart {
    pub(super) fn open(&self) -> bool {
        self.0.as_ref().is_some_and(|send| !send.is_closed())
    }

    pub(super) async fn queue(
        mut self,
        cluster: &Cluster,
        lease: Lease,
    ) -> Result<bool, ClusterError> {
        let send = self.0.take().ok_or(ClusterError::StaleLease)?;
        if let Err(lease) = send.send(lease) {
            cluster.release(&lease).await?;
            return Ok(false);
        }
        Ok(true)
    }
}

impl PostgresAgentStart {
    /// Enables observation for subsequent automatic callbacks on this timer.
    /// Subscribe before requesting START to include the first callback.
    /// Non-timer registrations and closed factories return `None`.
    ///
    /// Each wake that finds a due tick and a still-pending callback counts
    /// once. Missed wakeups are not reconstructed. Observation ends before
    /// settlement or on shutdown; manual firings never enter this counter.
    /// An adopted timer projects its PostgreSQL admission timestamp forward
    /// with monotonic elapsed time while the callback owns the SQL scope.
    pub fn observe_timer_skips(&self) -> Option<PostgresTimerSkips> {
        let slot = self.timer_skips.as_ref()?.upgrade()?;
        Some(PostgresTimerSkips(
            slot.get_or_init(|| watch::Sender::new(0)).subscribe(),
        ))
    }

    pub(super) fn reserve(&self) -> Option<ReservedStart> {
        let slot = ReservedStart(self.start.clone().try_lock_owned().ok()?);
        slot.open().then_some(slot)
    }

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

    pub(super) fn active(&self) -> Option<PostgresAgentHandle> {
        self.active.borrow().clone()
    }

    /// Returns the serving registration's authority for this exact generation.
    /// An authenticated adapter must still fence it in the command's SQL scope.
    #[cfg(feature = "postgres-agent-remote")]
    pub fn running_command_lease(&self, epoch: i64) -> Option<(Cluster, Lease)> {
        if self.destination.mode() != MemberMode::Serving {
            return None;
        }
        self.active()
            .filter(|agent| {
                agent.lease.epoch() == epoch
                    && !*agent.stop.borrow()
                    && agent.joined.borrow().is_none()
            })
            .map(|agent| (agent.cluster, agent.lease))
    }

    pub(super) async fn receive_relocation(
        &self,
        leadership: &Lease,
        source: &PostgresAgentHandle,
        confirm: Duration,
    ) -> Result<bool, PostgresAgentStopError> {
        self.request_with(async {
            source
                .cluster
                .validate_relocation(leadership, &source.lease, &self.destination)
                .await?;
            source.stop_and_join(confirm).await?;
            Ok(Some(
                self.cluster
                    .transfer_joined_agent(leadership, &source.lease, &self.destination)
                    .await?,
            ))
        })
        .await
    }

    async fn request_with<E: From<ClusterError>>(
        &self,
        claim: impl Future<Output = Result<Option<Lease>, E>>,
    ) -> Result<bool, E> {
        // Reserve first so a full or closed route cannot claim a lease.
        let Some(start) = self.reserve() else {
            return Ok(false);
        };
        let Some(lease) = claim.await? else {
            return Ok(false);
        };
        Ok(start.queue(&self.cluster, lease).await?)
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
        if !self.mode().starts_cluster_services() {
            return Err(HostError::ModeDisallows {
                mode: self.mode(),
                service_kind: "cluster",
            });
        }
        if destination.mode() == MemberMode::Warmup && cluster.is_projection_view(agent) {
            return Err(HostError::Invalid(
                "warm-up views require a projection-only factory",
            ));
        }
        self.register_startable_postgres_agent(cluster, destination, agent, factory)
    }

    /// Registers the normal START mailbox for a versioned view. A warm-up
    /// member must use a projection-only Host; a serving member uses Balanced.
    pub fn postgres_startable_projection_view<F, Fut>(
        &mut self,
        cluster: Cluster,
        destination: Node,
        store: Store,
        view: ProjectionVersion,
        factory: F,
    ) -> Result<PostgresAgentStart, HostError>
    where
        F: Fn(ServiceContext, AssignedProjectionView) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), ServiceFailure>> + Send + 'static,
    {
        let required_mode = match destination.mode() {
            MemberMode::Serving => RuntimeMode::Balanced,
            MemberMode::Warmup => RuntimeMode::ProjectionWarmup,
        };
        if self.mode() != required_mode {
            return Err(HostError::ModeDisallows {
                mode: self.mode(),
                service_kind: "assigned SQL view",
            });
        }
        let agent = view.agent_capability();
        if !cluster.is_projection_view(&agent) {
            return Err(HostError::Invalid(
                "view version is not a configured cluster agent",
            ));
        }
        let view_cluster = cluster.clone();
        let factory = Arc::new(factory);
        self.register_startable_postgres_agent(
            cluster,
            destination,
            &agent,
            move |context, lease| {
                let assigned = store.clone().assigned_projection_view(
                    view_cluster.clone(),
                    lease,
                    view.clone(),
                );
                let factory = factory.clone();
                async move {
                    let assigned = assigned.map_err(|_| ServiceFailure::Permanent)?;
                    factory(context, assigned).await
                }
            },
        )
    }

    fn register_startable_postgres_agent<F, Fut>(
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
        let (start, request) = oneshot::channel::<Lease>();
        let request = Arc::new(Mutex::new(Some(request)));
        let factory = Arc::new(factory);
        let run_cluster = cluster.clone();
        let (stop, _) = watch::channel(false);
        let (outcome, joined) = watch::channel(None);
        let (issued, active) = watch::channel(None);
        let control = Some(ServiceControl {
            stop: stop.clone(),
            joined: outcome,
        });
        self.add_service(
            agent,
            RestartPolicy::NEVER,
            move |mut context| {
                let (cluster, request, factory) =
                    (run_cluster.clone(), request.clone(), factory.clone());
                let (stop, joined, issued) = (stop.clone(), joined.clone(), issued.clone());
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
                            issued.send_replace(Some(PostgresAgentHandle {
                                cluster: cluster.clone(),
                                lease: lease.clone(),
                                stop,
                                joined,
                            }));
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
            listener: false,
            timer_skips: None,
            cluster,
            destination,
            agent: agent.into(),
            start: Arc::new(Mutex::new(Some(start))),
            active,
        })
    }
}
