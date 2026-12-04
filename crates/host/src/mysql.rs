use std::time::Duration;

use raddle_mysql::Store;
use raddle_mysql::responses::Error;

use crate::{HostError, ServiceContext, ServiceFailure};

/// Polling settings for one explicitly enrolled MySQL response store.
#[derive(Clone, Copy, Debug)]
pub struct MySqlResponseCleanup {
    interval: Duration,
    batch_size: u32,
}

impl MySqlResponseCleanup {
    /// Accepts a nonzero interval up to 24 hours and a batch size of 1–1000.
    pub fn new(interval: Duration, batch_size: u32) -> Result<Self, HostError> {
        if interval.is_zero()
            || interval > Duration::from_secs(86_400)
            || !(1..=1000).contains(&batch_size)
        {
            return Err(HostError::Invalid(
                "invalid MySQL response cleanup settings",
            ));
        }
        Ok(Self {
            interval,
            batch_size,
        })
    }
}

impl Default for MySqlResponseCleanup {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(300),
            batch_size: 1000,
        }
    }
}

/// Runs periodic cleanup through an explicitly registered `Host::service`.
/// One wake drains independently committed batches until a short batch.
/// The next wait starts after that pass. The first database batch establishes
/// readiness; shutdown drains at most the current bounded batch.
///
/// Authorize the entire supplied, migrated store before enrollment: every
/// tenant's expired responses and unanswered claims are eligible. Claims with
/// no deadline are kept. This service neither discovers other stores nor
/// configures the retention used by HTTP endpoints.
pub async fn mysql_response_cleanup(
    store: &Store,
    settings: MySqlResponseCleanup,
    mut context: ServiceContext,
) -> Result<(), ServiceFailure> {
    let shutdown = context.shutdown();
    loop {
        tokio::select! {
            biased;
            () = context.cancelled() => return Ok(()),
            () = tokio::time::sleep(settings.interval) => {}
        }
        while !*shutdown.borrow() {
            let removed = store
                .prune_store_http_responses(settings.batch_size)
                .await
                .map_err(|error| match error {
                    Error::Database(_) | Error::Timeout => ServiceFailure::Transient,
                    _ => ServiceFailure::Permanent,
                })?;
            context.set_ready(true);
            if removed < u64::from(settings.batch_size) {
                break;
            }
        }
    }
}
