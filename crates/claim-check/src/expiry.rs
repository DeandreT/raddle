//! Explicit application-hosted expiration for named claim-check bindings.

use std::time::Duration;

use chrono::Utc;
use raddle_host::{Host, HostError, RestartPolicy};

use crate::{Error, Filesystem, Sweep, Tenant};

/// An explicitly chosen binding's expiration strategy.
#[derive(Clone)]
#[non_exhaustive]
pub enum Source {
    /// Use the bounded capability-relative filesystem scan.
    Filesystem(Filesystem),
    /// Use the configured PostgreSQL expiry index and row locks.
    #[cfg(feature = "postgres")]
    Postgres(crate::Postgres),
    /// Use the configured JetStream metadata scan.
    #[cfg(feature = "nats")]
    JetStream(std::sync::Arc<crate::Nats>),
    /// This binding uses server lifecycle rather than application scanning.
    ProviderLifecycle,
}

/// Registers one bounded, concurrent-per-binding host service. Every call is
/// explicit; constructing a store does not start sweeping.
///
/// The cutoff is the stored per-payload deadline, determined when issuing the
/// claim. Retain payloads through the application's schedule, retries and
/// dead-letter replay window. Each interval performs one bounded batch.
/// Provider-managed lifecycle bindings log once when configured and start no task.
pub fn register(
    host: &mut Host,
    name: &str,
    source: Source,
    tenant: Tenant,
    interval: Duration,
    limit: u16,
) -> Result<(), HostError> {
    raddle::SubscriptionName::try_new(name)
        .map_err(|_| HostError::Invalid("invalid claim expiry name"))?;
    if !(Duration::from_millis(1)..=Duration::from_secs(86_400)).contains(&interval)
        || !(1..=4096).contains(&limit)
    {
        return Err(HostError::Invalid("invalid claim expiry settings"));
    }
    if matches!(source, Source::ProviderLifecycle) {
        tracing::warn!(
            binding = name,
            "claim expiry is managed by this provider's lifecycle"
        );
        return Ok(());
    }
    let binding = name.to_owned();
    host.service(name, RestartPolicy::NEVER, move |context| {
        let mut expiry = SweepState::new(source.clone());
        let tenant = tenant.clone();
        let binding = binding.clone();
        async move {
            let mut shutdown = context.shutdown();
            context.set_ready(true);
            while !*shutdown.borrow() {
                tokio::select! {
                    biased;
                    _ = shutdown.changed() => break,
                    () = tokio::time::sleep(interval) => {}
                }
                // Join the bounded operation instead of detaching it when
                // shutdown comes during in-flight filesystem work.
                if let Err(error) = expiry.step(&tenant, limit).await {
                    tracing::warn!(binding, %error, "claim expiry batch failed; will retry");
                }
            }
            Ok(())
        }
    })
}

enum SweepState {
    Filesystem(Filesystem, Option<Sweep>),
    #[cfg(feature = "postgres")]
    Postgres(crate::Postgres),
    #[cfg(feature = "nats")]
    JetStream(std::sync::Arc<crate::Nats>, Option<Box<crate::NatsScan>>),
    Lifecycle,
}

impl SweepState {
    fn new(source: Source) -> Self {
        match source {
            Source::Filesystem(store) => Self::Filesystem(store, None),
            #[cfg(feature = "postgres")]
            Source::Postgres(store) => Self::Postgres(store),
            #[cfg(feature = "nats")]
            Source::JetStream(store) => Self::JetStream(store, None),
            Source::ProviderLifecycle => Self::Lifecycle,
        }
    }

    async fn step(&mut self, tenant: &Tenant, limit: u16) -> Result<(), Error> {
        let cutoff = Utc::now();
        match self {
            Self::Filesystem(store, state) => {
                let store = store.clone();
                let tenant = tenant.clone();
                let prior = state.take();
                *state = tokio::task::spawn_blocking(move || {
                    let mut scan = prior.map_or_else(|| store.sweep(&tenant, cutoff), Ok)?;
                    let progress = scan.step(usize::from(limit))?;
                    Ok((!progress.complete).then_some(scan))
                })
                .await
                .map_err(|_| Error::Uncertain)??;
            }
            #[cfg(feature = "postgres")]
            Self::Postgres(store) => {
                store.sweep(tenant, cutoff, limit).await?;
            }
            #[cfg(feature = "nats")]
            Self::JetStream(store, state) => {
                let mut scan = match state.take() {
                    Some(scan) => scan,
                    None => Box::new(store.sweep(tenant, cutoff).await?),
                };
                let progress = scan.step(limit, limit).await;
                *state =
                    (!progress.as_ref().is_ok_and(|progress| progress.complete)).then_some(scan);
                progress?;
            }
            Self::Lifecycle => {}
        }
        Ok(())
    }
}
