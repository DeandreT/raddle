use std::time::Duration;

use raddle::transport::Transport;
use raddle_postgres::{
    DurabilityStore, DurabilityStoresReport, OutboxWorker, RecurringScheduler, Worker,
};

use crate::{
    Host, HostError, HostHandle, RestartPolicy, RuntimeMode, ServiceContext, ServiceFailure,
};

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

/// Validated bounded PostgreSQL polling settings.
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
}

impl Host {
    /// Registers a PostgreSQL recurring scheduler in a managed messaging host.
    /// A scheduler and the ordinary inbox worker are both needed to execute
    /// local occurrences. Configure and migrate the store before running it.
    pub fn postgres_recurring(
        &mut self,
        name: &str,
        scheduler: RecurringScheduler,
        settings: PollSettings,
        restart: RestartPolicy,
    ) -> Result<(), HostError> {
        let scheduler = std::sync::Arc::new(scheduler);
        self.messaging_service(name, restart, move |mut context| {
            let scheduler = scheduler.clone();
            async move {
                loop {
                    if *context.shutdown().borrow() {
                        return Ok(());
                    }
                    scheduler
                        .run_once(settings.limit, settings.limit)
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
        })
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

/// Hosts a real confirmed outbox worker through bounded `run_once` calls.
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
        raddle_postgres::Error::Database(_) | raddle_postgres::Error::StaleClaim => {
            ServiceFailure::Transient
        }
        _ => ServiceFailure::Permanent,
    }
}
