use std::time::Duration;

use raddle_mysql::{Store, responses::Error};

use crate::{HostError, ServiceContext, ServiceFailure};

/// One explicitly authorized store, including all its tenants. No store
/// discovery or automatic enrollment. Register `run` with `Host::service`.
#[derive(Clone)]
pub struct MySqlResponseCleanup {
    store: Store,
    interval: Duration,
    batch_size: u32,
}

impl MySqlResponseCleanup {
    /// Select a nonzero interval up to 24 hours and a batch of 1–1000 rows.
    pub fn new(store: Store, interval: Duration, batch_size: u32) -> Result<Self, HostError> {
        if interval.is_zero()
            || interval > Duration::from_secs(86_400)
            || !(1..=1000).contains(&batch_size)
        {
            return Err(HostError::Invalid(
                "invalid MySQL response cleanup settings",
            ));
        }
        Ok(Self {
            store,
            interval,
            batch_size,
        })
    }

    /// One committed batch per interval, with no catch-up loop. Readiness
    /// requires a successful database call. Shutdown finishes the current batch.
    pub async fn run(self, mut context: ServiceContext) -> Result<(), ServiceFailure> {
        loop {
            tokio::select! {
                biased;
                () = context.cancelled() => return Ok(()),
                () = tokio::time::sleep(self.interval) => {}
            }
            self.store
                .prune_response_claims(self.batch_size)
                .await
                .map_err(|error| match error {
                    Error::Database(_) | Error::Timeout => ServiceFailure::Transient,
                    _ => ServiceFailure::Permanent,
                })?;
            context.set_ready(true);
        }
    }
}
