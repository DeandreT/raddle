use std::{collections::BTreeSet, future::Future, pin::Pin, time::Duration};

use chrono::{DateTime, Utc};
use raddle::transport::Transport;
use sqlx::PgConnection;
use tokio::time::{Instant, timeout_at};

use super::outbox_recovery::{PassLock, try_pass_lock, validate_pass_bounds};
use crate::{DeliveryKind, Error, OutboxWorker, RetryPolicy, Store, Worker};

/// Explicit retention for one tenant. No duplicate-protection records are
/// removed unless the caller supplies a cutoff for their particular stage.
#[derive(Clone, Copy)]
pub struct PassRetention<'a> {
    /// Trusted tenant whose retained records may be pruned.
    pub tenant: &'a str,
    /// Remove completed deliveries older than this cutoff.
    pub completed_before: Option<DateTime<Utc>>,
    /// Remove idempotency entries older than this cutoff.
    pub idempotency_before: Option<DateTime<Utc>>,
}

/// Batch and time bounds for an explicitly triggered PostgreSQL store pass.
#[derive(Clone, Copy)]
pub struct DurabilityPassOptions<'a> {
    /// At most this many jobs per claim or records per retention page (1–256).
    pub batch_size: u32,
    /// Total cooperative execution budget, including extension futures.
    pub max_duration: Duration,
    /// Optional caller-chosen duplicate-protection cutoff.
    pub retention: Option<PassRetention<'a>>,
}

/// One stage of a PostgreSQL durability pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum DurabilityStage {
    /// Send due outbox jobs and recover expired outbox leases.
    Outgoing,
    /// Execute due scheduled and ordinary inbox jobs for registered handlers.
    Incoming,
    /// Prune old completed deliveries.
    CompletedRetention,
    /// Prune old idempotency entries.
    IdempotencyRetention,
    /// An application-supplied stage.
    Extension(&'static str),
}

/// Work observed by one stage.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct DurabilityProgress {
    /// Claims observed or records pruned. Claims include unsuccessful attempts.
    pub processed: u64,
    /// Eligible work may remain after this stage.
    pub remaining: bool,
}

/// Result of one stage. A deadline may leave previously admitted claims
/// recoverable; it never confirms an interrupted operation's effects.
#[derive(Debug)]
#[non_exhaustive]
pub enum DurabilityStageOutcome {
    /// The stage returned a result.
    Completed(DurabilityProgress),
    /// The stage returned a failure.
    Failed(Error),
    /// No attempt was made because authority or budget was unavailable.
    NotRun,
    /// The stage exhausted the pass budget.
    TimedOut,
}

/// Result for one store under its transaction-scoped pass lock.
#[derive(Debug, Default)]
pub struct DurabilityPassReport {
    /// Another pass already held this store's lock.
    pub skipped: bool,
    /// No new stage was admitted beyond the budget.
    pub timed_out: bool,
    /// Lock acquisition, use or release failed. Do not infer exclusivity if
    /// the lock connection disappeared before completion.
    pub lock_error: Option<Error>,
    /// Scheduled stages in execution order.
    pub stages: Vec<(DurabilityStage, DurabilityStageOutcome)>,
}

impl DurabilityPassReport {
    /// A later pass may see work, including when this one could not check it.
    pub fn has_more_work(&self) -> bool {
        self.skipped
            || self.timed_out
            || self.lock_error.is_some()
            || self.stages.iter().any(|(_, stage)| match stage {
                DurabilityStageOutcome::Completed(progress) => progress.remaining,
                _ => true,
            })
    }
}

/// One cancellable extension step running under the store's pass lock.
pub type DurabilityStepFuture<'a> =
    Pin<Box<dyn Future<Output = Result<DurabilityProgress, Error>> + Send + 'a>>;

/// Extension that performs one bounded page and reports whether more work may
/// remain. The pass may drop the future at its deadline; do not detach work.
pub trait DurabilityExtension: Sync {
    /// Name to include in the stage report.
    fn name(&self) -> &'static str;
    /// Processes one page against the same store with the caller's batch bound.
    fn run<'a>(&'a self, store: &'a Store, batch_size: u32) -> DurabilityStepFuture<'a>;
}

/// One explicitly named store in an application's durability pass.
pub struct DurabilityStore<'a, T> {
    /// Unique name used in the aggregate report.
    pub name: &'a str,
    /// A pass configured for this store's handlers and transport.
    pub pass: &'a DurabilityPass<T>,
    /// Optional retention configured for this store only.
    pub retention: Option<PassRetention<'a>>,
    /// Store-specific extensions.
    pub extensions: &'a [&'a dyn DurabilityExtension],
}

/// One externally triggered pass across the application's configured stores.
#[derive(Debug, Default)]
pub struct DurabilityStoresReport<'a> {
    /// The shared budget prevented completion of the entire pass.
    pub timed_out: bool,
    /// Input order. `None` means the deadline prevented touching this store.
    pub stores: Vec<(&'a str, Option<DurabilityPassReport>)>,
}

impl DurabilityStoresReport<'_> {
    /// A skipped, failed, incomplete or unattempted store may still have work.
    pub fn has_more_work(&self) -> bool {
        self.timed_out
            || self.stores.iter().any(|(_, report)| {
                report
                    .as_ref()
                    .is_none_or(DurabilityPassReport::has_more_work)
            })
    }
}

/// Runs registered PostgreSQL stores in order with one shared deadline.
/// A busy or failed store does not prevent work on later stores. Validate the
/// whole registration before claiming work from any store.
pub async fn run_durability_stores<'a, T: Transport>(
    stores: &[DurabilityStore<'a, T>],
    batch_size: u32,
    max_duration: Duration,
) -> Result<DurabilityStoresReport<'a>, Error> {
    let mut report = DurabilityStoresReport::default();
    if stores.is_empty() {
        return Ok(report);
    }
    let mut names = BTreeSet::new();
    for store in stores {
        if raddle::SubscriptionName::try_new(store.name).is_err() || !names.insert(store.name) {
            return Err(Error::Invalid("invalid or duplicate durability store name"));
        }
        store.pass.validate(DurabilityPassOptions {
            batch_size,
            max_duration,
            retention: store.retention,
        })?;
    }
    let deadline = Instant::now() + max_duration;
    for store in stores {
        let result = if Instant::now() >= deadline {
            report.timed_out = true;
            None
        } else {
            let result = store
                .pass
                .run_until(
                    DurabilityPassOptions {
                        batch_size,
                        max_duration,
                        retention: store.retention,
                    },
                    store.extensions,
                    deadline,
                )
                .await;
            report.timed_out |= result.timed_out;
            Some(result)
        };
        report.stores.push((store.name, result));
    }
    Ok(report)
}

/// An explicitly triggered pass over a single PostgreSQL message store.
/// Use without ordinary pollers against the same work: only callers of this
/// pass and the standalone outbox pass share its advisory lock.
pub struct DurabilityPass<T> {
    store: Store,
    inbox: Worker,
    outbox: OutboxWorker<T>,
}

impl<T: Transport> DurabilityPass<T> {
    /// Uses one store for inbox, outbox and retention.
    pub fn new(store: Store, transport: T, policy: RetryPolicy) -> Self {
        Self {
            inbox: Worker::new(store.clone(), policy),
            outbox: OutboxWorker::new(store.clone(), transport, policy),
            store,
        }
    }

    /// Registers transactional inbox handlers on the pass's worker.
    pub fn inbox(&mut self) -> &mut Worker {
        &mut self.inbox
    }

    /// Runs phases in order under the same nonblocking transaction-scoped
    /// lock. Due jobs are claimed directly from the native queue; future jobs
    /// stay scheduled. Failure of one stage is recorded and subsequent stages
    /// can proceed only while the lock and time budget remain available.
    pub async fn run(
        &self,
        options: DurabilityPassOptions<'_>,
        extensions: &[&dyn DurabilityExtension],
    ) -> Result<DurabilityPassReport, Error> {
        self.validate(options)?;
        let deadline = Instant::now() + options.max_duration;
        Ok(self.run_until(options, extensions, deadline).await)
    }

    fn validate(&self, options: DurabilityPassOptions<'_>) -> Result<(), Error> {
        validate_pass_bounds(&self.store, options.batch_size, options.max_duration)?;
        if let Some(retention) = options.retention
            && (retention.tenant.is_empty() || retention.tenant.len() > 128)
        {
            return Err(Error::Invalid("invalid retention tenant"));
        }
        Ok(())
    }

    async fn run_until(
        &self,
        options: DurabilityPassOptions<'_>,
        extensions: &[&dyn DurabilityExtension],
        deadline: Instant,
    ) -> DurabilityPassReport {
        let mut report = DurabilityPassReport::default();
        let (mut guard, cutoff) = match try_pass_lock(&self.store, deadline).await {
            Ok(PassLock::Acquired(guard, cutoff)) => (guard, cutoff),
            Ok(PassLock::Skipped) => {
                report.skipped = true;
                return report;
            }
            Ok(PassLock::TimedOut) => {
                report.timed_out = true;
                return report;
            }
            Err(error) => {
                report.lock_error = Some(error);
                return report;
            }
        };

        let mut steps = vec![Step::Outgoing, Step::Incoming];
        if let Some(retention) = options.retention {
            if let Some(before) = retention.completed_before {
                steps.push(Step::Completed(retention.tenant, before));
            }
            if let Some(before) = retention.idempotency_before {
                steps.push(Step::Idempotency(retention.tenant, before));
            }
        }
        steps.extend(extensions.iter().copied().map(Step::Extension));
        for step in steps {
            let stage = step.stage();
            let outcome = if report.lock_error.is_some() || Instant::now() >= deadline {
                report.timed_out |= Instant::now() >= deadline;
                DurabilityStageOutcome::NotRun
            } else {
                match timeout_at(deadline, database_clock(&mut guard)).await {
                    Ok(Ok(_)) => {
                        match timeout_at(
                            deadline,
                            self.run_step(step, &mut guard, cutoff, options.batch_size, deadline),
                        )
                        .await
                        {
                            Ok(Ok(progress)) => DurabilityStageOutcome::Completed(progress),
                            Ok(Err(error)) => DurabilityStageOutcome::Failed(error),
                            Err(_) => {
                                report.timed_out = true;
                                DurabilityStageOutcome::TimedOut
                            }
                        }
                    }
                    Ok(Err(error)) => {
                        report.lock_error = Some(error);
                        DurabilityStageOutcome::NotRun
                    }
                    Err(_) => {
                        report.timed_out = true;
                        DurabilityStageOutcome::NotRun
                    }
                }
            };
            report.stages.push((stage, outcome));
        }
        match timeout_at(deadline, guard.rollback()).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                report.lock_error.get_or_insert(error.into());
            }
            Err(_) => report.timed_out = true,
        }
        report
    }

    async fn run_step(
        &self,
        step: Step<'_>,
        guard: &mut PgConnection,
        cutoff: DateTime<Utc>,
        batch_size: u32,
        deadline: Instant,
    ) -> Result<DurabilityProgress, Error> {
        let processed = match step {
            Step::Outgoing => {
                let report = self
                    .outbox
                    .recover_outbox(guard, cutoff, batch_size, deadline)
                    .await?;
                return Ok(DurabilityProgress {
                    processed: report.claimed as u64,
                    remaining: report.has_more_work(),
                });
            }
            Step::Incoming => return self.recover_inbox(guard, batch_size, deadline).await,
            Step::Completed(tenant, before) => {
                self.store
                    .prune_completed(tenant, before, batch_size)
                    .await?
            }
            Step::Idempotency(tenant, before) => {
                self.store
                    .prune_idempotency(tenant, before, batch_size)
                    .await?
            }
            Step::Extension(extension) => return extension.run(&self.store, batch_size).await,
        };
        Ok(DurabilityProgress {
            processed,
            remaining: processed == u64::from(batch_size),
        })
    }

    async fn recover_inbox(
        &self,
        guard: &mut PgConnection,
        batch_size: u32,
        deadline: Instant,
    ) -> Result<DurabilityProgress, Error> {
        let destinations = self.inbox.destinations();
        let mut progress = DurabilityProgress::default();
        let mut now = database_clock(guard).await?;
        while Instant::now() < deadline {
            let count = self
                .inbox
                .run_registered(&destinations, batch_size, now)
                .await?;
            progress.processed += count as u64;
            now = database_clock(guard).await?;
            progress.remaining = Store::recovery_remaining(
                guard,
                DeliveryKind::Local,
                Some(&destinations),
                now,
                now,
            )
            .await?;
            if !progress.remaining || count == 0 {
                break;
            }
        }
        Ok(progress)
    }
}

enum Step<'a> {
    Outgoing,
    Incoming,
    Completed(&'a str, DateTime<Utc>),
    Idempotency(&'a str, DateTime<Utc>),
    Extension(&'a dyn DurabilityExtension),
}

impl Step<'_> {
    fn stage(&self) -> DurabilityStage {
        match self {
            Self::Outgoing => DurabilityStage::Outgoing,
            Self::Incoming => DurabilityStage::Incoming,
            Self::Completed(..) => DurabilityStage::CompletedRetention,
            Self::Idempotency(..) => DurabilityStage::IdempotencyRetention,
            Self::Extension(extension) => DurabilityStage::Extension(extension.name()),
        }
    }
}

async fn database_clock(guard: &mut PgConnection) -> Result<DateTime<Utc>, Error> {
    Ok(sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(guard)
        .await?)
}
