use std::time::Duration;

use raddle::transport::Transport;
use raddle_postgres::{
    CoordinatedExclusiveInbox, DurabilityStore, DurabilityStoresReport, InboxRecoveryPlan,
    OutboxWorker, Worker, cluster::ClusterError,
};

use crate::{HostError, HostHandle, RuntimeMode, ServiceContext, ServiceFailure};

/// Refusal to start a durability pass, or invalid pass configuration.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum HostDurabilityError {
    /// No store was touched because the host does not allow manual recovery.
    #[error("a durability pass requires ServerlessWithOutbox mode (configured: {0:?})")]
    Mode(RuntimeMode),
    /// The stores or bounds were invalid.
    #[error(transparent)]
    Store(#[from] raddle_postgres::Error),
}

impl HostHandle {
    /// Explicitly runs the configured PostgreSQL stores within one shared budget.
    /// Available only in `ServerlessWithOutbox`; no hosted worker is started.
    pub async fn run_durability_pass<'a, T: Transport>(
        &self,
        stores: &[DurabilityStore<'a, T>],
        batch_size: u32,
        max_duration: Duration,
    ) -> Result<DurabilityStoresReport<'a>, HostDurabilityError> {
        if self.mode() != RuntimeMode::ServerlessWithOutbox {
            return Err(HostDurabilityError::Mode(self.mode()));
        }
        Ok(raddle_postgres::run_durability_stores(stores, batch_size, max_duration).await?)
    }
}

/// Validated bounded settings for a managed polling service.
#[derive(Clone, Copy, Debug)]
pub struct PollSettings {
    limit: u32,
    interval: Duration,
}

impl PollSettings {
    /// Accepts 1..=256 claims and an idle interval in 1ms..=60s.
    pub fn new(limit: u32, interval: Duration) -> Result<Self, HostError> {
        if !(1..=256).contains(&limit)
            || !(Duration::from_millis(1)..=Duration::from_secs(60)).contains(&interval)
        {
            return Err(HostError::Invalid("invalid PostgreSQL polling bounds"));
        }
        Ok(Self { limit, interval })
    }

    /// Maximum number of records discovered in one poll.
    pub fn limit(self) -> u32 {
        self.limit
    }

    /// Time to wait before polling again.
    pub fn interval(self) -> Duration {
        self.interval
    }
}

/// Hosts a real transactional worker. Readiness follows its first successful
/// database batch, not task startup. A batch drains before cooperative shutdown.
///
/// Keep handler registration and migrations outside the service factory. Forced
/// host abort may leave leases for recovery; it does not undo committed work.
pub async fn postgres_worker(
    worker: &Worker,
    settings: PollSettings,
    context: ServiceContext,
) -> Result<(), ServiceFailure> {
    if !context.mode().starts_messaging_services() {
        return Err(ServiceFailure::Permanent);
    }
    if *context.shutdown().borrow() {
        return Ok(());
    }
    worker.run_once(settings.limit).await.map_err(classify)?;
    context.set_ready(true);
    worker
        .run(settings.limit, settings.interval, context.shutdown())
        .await
        .map_err(classify)
}

/// Runs one registered exclusive inbox service in Balanced mode. Standby hosts
/// stay not-ready; an active listener is ready after a successful poll, including an empty inbox.
///
/// `settings` bounds abandoned-claim release and the delay between polls.
/// Configure membership and assignment TTLs to cover that delay and the longest
/// poll. The handler transaction holds the existing namespace-wide fence. Size
/// the cluster operation budget for the time handlers can spend in a transaction
/// and other operations can spend waiting on that fence. Shutdown drains the
/// current poll before releasing an endpoint assignment. A leader-pinned
/// listener instead follows the current lease supplied by the application;
/// this service does not elect, renew or release that leadership lease.
pub async fn postgres_exclusive_inbox(
    listener: &mut CoordinatedExclusiveInbox,
    settings: PollSettings,
    mut context: ServiceContext,
) -> Result<(), ServiceFailure> {
    if !context.mode().starts_cluster_services() {
        return Err(ServiceFailure::Permanent);
    }
    loop {
        if *context.shutdown().borrow() {
            return listener.deactivate().await.map_err(classify);
        }
        let owns_endpoint = listener.poll(settings.limit).await.map_err(classify)?;
        context.set_ready(owns_endpoint);
        tokio::select! {
            biased;
            _ = context.cancelled() => return listener.deactivate().await.map_err(classify),
            _ = tokio::time::sleep(settings.interval) => {}
        }
    }
}

/// Hosts read-only dormant inbox planning followed by bounded ordinary dispatch.
///
/// Configure one service per store. The observer sees due counts and commands
/// before dispatch. Exclusive and leader-pinned work stays with its listener.
/// Readiness follows the first successful pass; shutdown drains the current pass.
pub async fn postgres_inbox_recovery(
    worker: &Worker,
    settings: PollSettings,
    mut context: ServiceContext,
    mut observe: impl FnMut(&InboxRecoveryPlan<'_>) + Send,
) -> Result<(), ServiceFailure> {
    if !context.mode().starts_messaging_services() {
        return Err(ServiceFailure::Permanent);
    }
    loop {
        if *context.shutdown().borrow() {
            return Ok(());
        }
        let plan = worker.plan_inbox_recovery().await.map_err(classify)?;
        if *context.shutdown().borrow() {
            return Ok(());
        }
        observe(&plan);
        plan.dispatch(settings.limit).await.map_err(classify)?;
        context.set_ready(true);
        tokio::select! {
            biased;
            _ = context.cancelled() => return Ok(()),
            _ = tokio::time::sleep(settings.interval) => {}
        }
    }
}

/// Hosts a real confirmed outbox worker through bounded polls. Cooperative
/// shutdown interrupts pending transport sends, then joins fenced release;
/// scheduled retries keep their persisted eligibility time.
/// Readiness means a database batch succeeded, **not** that an idle transport
/// connection has been probed. Applications needing broker readiness must probe
/// it explicitly in their service before reporting readiness instead.
pub async fn postgres_outbox<T: Transport>(
    worker: &OutboxWorker<T>,
    settings: PollSettings,
    mut context: ServiceContext,
) -> Result<(), ServiceFailure> {
    if !context.mode().starts_messaging_services() {
        return Err(ServiceFailure::Permanent);
    }
    loop {
        if *context.shutdown().borrow() {
            return Ok(());
        }
        worker
            .run_once_until_shutdown(settings.limit, context.shutdown())
            .await
            .map_err(classify)?;
        context.set_ready(true);
        tokio::select! {
            biased;
            _ = context.cancelled() => return Ok(()),
            _ = tokio::time::sleep(settings.interval) => {}
        }
    }
}

fn classify(error: raddle_postgres::Error) -> ServiceFailure {
    match error {
        raddle_postgres::Error::Database(_)
        | raddle_postgres::Error::StaleClaim
        | raddle_postgres::Error::Cluster(ClusterError::Database(_) | ClusterError::Timeout) => {
            ServiceFailure::Transient
        }
        _ => ServiceFailure::Permanent,
    }
}
