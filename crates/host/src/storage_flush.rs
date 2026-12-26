use std::{fmt, time::Duration};

use raddle::transport::Transport;
use raddle_postgres::{
    DurabilityStage, DurabilityStageOutcome, DurabilityStore, DurabilityStoresReport,
};

use crate::{HostDurabilityError, HostHandle};

/// One application-owned `storage flush` invocation. The application supplies
/// the same host, stores, handlers and transports as for a direct pass.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StorageFlush {
    batch_size: u32,
    max_duration: Duration,
}

impl Default for StorageFlush {
    fn default() -> Self {
        Self {
            batch_size: 100,
            max_duration: Duration::from_secs(30),
        }
    }
}

/// Invalid invocation. Never echoes arguments.
#[derive(Debug, thiserror::Error)]
#[error(
    "usage: storage flush [--max-duration|-d SECONDS (1..3600)] [--batch-size|-b ITEMS (1..256)]"
)]
pub struct StorageFlushUsage;

impl StorageFlush {
    /// Parse the command without the executable name. Both options are optional;
    /// each may occur once. The batch bound applies per claim, not per pass.
    pub fn parse(
        args: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> Result<Self, StorageFlushUsage> {
        let mut args = args.into_iter();
        if !args.next().is_some_and(|v| v.as_ref() == "storage")
            || !args.next().is_some_and(|v| v.as_ref() == "flush")
        {
            return Err(StorageFlushUsage);
        }
        let mut batch = None;
        let mut seconds = None;
        while let Some(flag) = args.next() {
            let number = args.next().ok_or(StorageFlushUsage)?;
            let value = number
                .as_ref()
                .parse::<u32>()
                .map_err(|_| StorageFlushUsage)?;
            match flag.as_ref() {
                "--batch-size" | "-b" if batch.is_none() => batch = Some(value),
                "--max-duration" | "-d" if seconds.is_none() => seconds = Some(value),
                _ => return Err(StorageFlushUsage),
            }
        }
        let defaults = Self::default();
        Self::new(
            batch.unwrap_or(defaults.batch_size),
            seconds.map_or(defaults.max_duration, |n| Duration::from_secs(n.into())),
        )
    }

    /// Validate native pass bounds. Direct callers can use subsecond budgets.
    pub fn new(batch_size: u32, max_duration: Duration) -> Result<Self, StorageFlushUsage> {
        if !(1..=256).contains(&batch_size)
            || !(Duration::from_millis(1)..=Duration::from_secs(3600)).contains(&max_duration)
        {
            return Err(StorageFlushUsage);
        }
        Ok(Self {
            batch_size,
            max_duration,
        })
    }

    /// Trigger once on a serverless-with-outbox host. Startup and joined
    /// shutdown belong to the application. Never start a competing poller.
    pub async fn run<'a, T: Transport>(
        self,
        host: &HostHandle,
        stores: &[DurabilityStore<'a, T>],
    ) -> Result<FlushReport<'a>, HostDurabilityError> {
        if stores.is_empty() {
            return Err(raddle_postgres::Error::Invalid("storage flush requires a store").into());
        }
        host.run_durability_pass(stores, self.batch_size, self.max_duration)
            .await
            .map(FlushReport)
    }
}

/// Ordered command view of the native report. Display includes only validated
/// store aliases, fixed labels and counters, never SQL errors or extension names.
pub struct FlushReport<'a>(DurabilityStoresReport<'a>);

impl<'a> FlushReport<'a> {
    /// Inspect the underlying result in application code.
    pub fn report(&self) -> &DurabilityStoresReport<'a> {
        &self.0
    }

    /// A busy store or more eligible work alone is not a command failure.
    pub fn failed(&self) -> bool {
        self.0.timed_out
            || self.0.stores.iter().any(|(_, store)| {
                store.as_ref().is_none_or(|s| {
                    s.timed_out
                        || s.lock_error.is_some()
                        || s.stages.iter().any(|(_, outcome)| {
                            !matches!(outcome, DurabilityStageOutcome::Completed(_))
                        })
                })
            })
    }
}

impl fmt::Display for FlushReport<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (name, store) in &self.0.stores {
            let Some(store) = store else {
                writeln!(f, "store={name} attempted=false")?;
                continue;
            };
            writeln!(
                f,
                "store={name} attempted=true skipped={} timed_out={} lock_failed={}",
                store.skipped,
                store.timed_out,
                store.lock_error.is_some()
            )?;
            for (stage, outcome) in &store.stages {
                let label = match stage {
                    DurabilityStage::Outgoing => "outgoing",
                    DurabilityStage::Incoming => "incoming",
                    DurabilityStage::CompletedRetention => "completed_retention",
                    DurabilityStage::IdempotencyRetention => "idempotency_retention",
                    _ => "extension",
                };
                write!(f, "  {label} ")?;
                match outcome {
                    DurabilityStageOutcome::Completed(p) => writeln!(
                        f,
                        "completed processed={} remaining={}",
                        p.processed, p.remaining
                    )?,
                    DurabilityStageOutcome::Failed(_) => writeln!(f, "failed")?,
                    DurabilityStageOutcome::TimedOut => writeln!(f, "timed_out")?,
                    _ => writeln!(f, "not_run")?,
                }
            }
        }
        write!(
            f,
            "timed_out={} has_more_work={} failed={}",
            self.0.timed_out,
            self.0.has_more_work(),
            self.failed()
        )
    }
}
