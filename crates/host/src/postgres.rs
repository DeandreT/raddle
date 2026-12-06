use std::future::Future;
use std::time::Duration;

use raddle::transport::Transport;
use raddle_postgres::{
    CoordinatedExclusiveInbox, CoordinatedExclusiveRecoveryState,
    CoordinatedExclusiveRecoveryStore, InboxRecoveryPlan, OutboxWorker, Worker,
    cluster::ClusterError, recover_coordinated_exclusive_stores,
};
use tokio::sync::watch;

use crate::{HostError, ServiceContext, ServiceFailure};

/// Validated bounded PostgreSQL polling settings.
#[derive(Clone, Copy, Debug)]
pub struct PollSettings {
    limit: u32,
    interval: Duration,
}

impl PollSettings {
    /// Accepts a page size of 1..=256 and an idle interval in 1ms..=60s.
    pub fn new(limit: u32, interval: Duration) -> Result<Self, HostError> {
        if !(1..=256).contains(&limit)
            || !(Duration::from_millis(1)..=Duration::from_secs(60)).contains(&interval)
        {
            return Err(HostError::Invalid("invalid PostgreSQL polling bounds"));
        }
        Ok(Self { limit, interval })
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

/// Runs one registered exclusive inbox service. Standby hosts stay not-ready;
/// an owner is ready after a successful poll, including an empty inbox.
///
/// `settings` bounds abandoned-claim release and the delay between polls.
/// Configure membership and assignment TTLs to cover that delay and the longest
/// poll. The handler transaction holds the existing namespace-wide fence. Size
/// the cluster operation budget for the time handlers can spend in a transaction
/// and other operations can spend waiting on that fence. Shutdown drains the
/// current poll before releasing the assignment. If the host is aborted,
/// database-clock expiry allows another host to take over.
pub async fn postgres_exclusive_inbox(
    listener: &mut CoordinatedExclusiveInbox,
    settings: PollSettings,
    mut context: ServiceContext,
) -> Result<(), ServiceFailure> {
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

/// Hosts coordinated recovery for one listener across independently fenced
/// stores. `accepting` is sampled before each pass. Per-store failures and
/// standby bindings are reported without stopping the service. The service is
/// ready once all configured stores report ownership in the same pass.
///
/// Cooperative shutdown joins the current pass, then deactivates every binding.
/// The application owns membership and any supplied leadership assignments.
pub async fn postgres_exclusive_store_sweep(
    stores: &mut [CoordinatedExclusiveRecoveryStore<'_>],
    settings: PollSettings,
    mut context: ServiceContext,
    accepting: watch::Receiver<bool>,
    mut observe: impl FnMut(&[(&str, CoordinatedExclusiveRecoveryState)]) + Send,
) -> Result<(), ServiceFailure> {
    if stores.is_empty() {
        return Ok(());
    }
    while !*context.shutdown().borrow() {
        let accepting = *accepting.borrow();
        let report = recover_coordinated_exclusive_stores(stores, settings.limit, accepting)
            .await
            .map_err(classify)?;
        context.set_ready(
            report
                .iter()
                .all(|(_, state)| matches!(state, CoordinatedExclusiveRecoveryState::Owned)),
        );
        observe(&report);
        tokio::select! {
            biased;
            () = context.cancelled() => break,
            () = tokio::time::sleep(settings.interval) => {}
        }
    }
    deactivate_sweep_bindings(stores).await
}

/// Application-owned discovery of the stores that can hold this listener's
/// work. A provider retains each store's worker and fence across refreshes.
pub trait PostgresExclusiveStoreProvider: Send {
    /// Refreshes live store bindings from the configured catalog. A failed
    /// refresh prevents polling in this pass. To remove an active binding,
    /// deactivate it before dropping it.
    fn refresh(&mut self) -> impl Future<Output = Result<(), raddle_postgres::Error>> + Send;

    /// Borrows the current bindings without contacting the catalog. Host uses
    /// these on shutdown to deactivate all remaining store assignments.
    fn bindings(&mut self) -> Vec<CoordinatedExclusiveRecoveryStore<'_>>;
}

/// Store-local sweep results, or an error that prevented the pass.
pub type PostgresExclusiveStoreReport<'a> =
    Result<&'a [(&'a str, CoordinatedExclusiveRecoveryState)], &'a raddle_postgres::Error>;

/// Runs one coordinated listener across the stores currently discovered by its
/// provider. A latched circuit does not touch the catalog or any work store.
/// Discovery and validation errors mark the service unready and are reported
/// before the next poll. Store-local failures remain on their own report rows.
pub async fn postgres_discovered_exclusive_store_sweep(
    provider: &mut impl PostgresExclusiveStoreProvider,
    settings: PollSettings,
    mut context: ServiceContext,
    accepting: watch::Receiver<bool>,
    mut observe: impl FnMut(PostgresExclusiveStoreReport<'_>) + Send,
) -> Result<(), ServiceFailure> {
    while !*context.shutdown().borrow() {
        let was_accepting = *accepting.borrow();
        let refresh = if was_accepting {
            provider.refresh().await
        } else {
            Ok(())
        };
        if *context.shutdown().borrow() {
            break;
        }
        let report = match refresh {
            Ok(()) => {
                let mut stores = provider.bindings();
                let accepting = was_accepting && *accepting.borrow();
                recover_coordinated_exclusive_stores(&mut stores, settings.limit, accepting).await
            }
            Err(error) => Err(error),
        };
        context.set_ready(report.as_ref().is_ok_and(|stores| {
            !stores.is_empty()
                && stores
                    .iter()
                    .all(|(_, state)| matches!(state, CoordinatedExclusiveRecoveryState::Owned))
        }));
        observe(report.as_deref());
        tokio::select! {
            biased;
            () = context.cancelled() => break,
            () = tokio::time::sleep(settings.interval) => {}
        }
    }
    deactivate_sweep_bindings(&mut provider.bindings()).await
}

async fn deactivate_sweep_bindings(
    stores: &mut [CoordinatedExclusiveRecoveryStore<'_>],
) -> Result<(), ServiceFailure> {
    let mut failure = None;
    for binding in stores {
        if let Err(error) = binding.inbox.deactivate().await {
            failure.get_or_insert_with(|| classify(error));
        }
    }
    failure.map_or(Ok(()), Err)
}

/// Hosts general dormant inbox recovery for the worker's configured store.
///
/// Register one service per store. `observe` sees that store's read-only
/// counts and selected destinations before dispatch. Each pass takes at most
/// one configured page per destination. Exclusive custody stays with its
/// listener. Readiness follows the first successful pass; cooperative shutdown
/// drains the in-flight pass.
pub async fn postgres_inbox_recovery(
    worker: &Worker,
    settings: PollSettings,
    mut context: ServiceContext,
    mut observe: impl FnMut(&InboxRecoveryPlan<'_>) + Send,
) -> Result<(), ServiceFailure> {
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

/// Hosts a real confirmed outbox worker through bounded `run_once` calls.
/// Readiness means a database batch succeeded, **not** that an idle transport
/// connection has been probed. Applications needing broker readiness must probe
/// it explicitly in their service before reporting readiness instead.
pub async fn postgres_outbox<T: Transport>(
    worker: &OutboxWorker<T>,
    settings: PollSettings,
    mut context: ServiceContext,
) -> Result<(), ServiceFailure> {
    loop {
        if *context.shutdown().borrow() {
            return Ok(());
        }
        worker.run_once(settings.limit).await.map_err(classify)?;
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
