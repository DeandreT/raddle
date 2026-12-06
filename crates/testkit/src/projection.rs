//! Waits for committed checkpoints selected by an application test.

use std::collections::BTreeSet;
use std::future::Future;
use std::time::Duration;

use tokio::time::{Instant, sleep, timeout_at};

/// One scoped projection checkpoint and the last revision the test requires.
#[derive(Clone, Copy, Debug)]
pub struct Checkpoint<'a> {
    /// Unique test-owned label, such as `ancillary.billing`.
    pub name: &'a str,
    /// Target revision. Zero means there are no relevant events to wait for.
    pub revision: u64,
}

/// The requested checkpoints could not be observed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum CheckpointError<'a, E> {
    /// Positive, representable time bounds and unique, nonempty labels are required.
    #[error("invalid checkpoint wait configuration")]
    Invalid,
    /// The application's read-only probe failed.
    #[error("could not read projection checkpoint {name}: {error}")]
    Probe {
        /// Label of the checkpoint that failed.
        name: &'a str,
        /// Original probe failure.
        error: E,
    },
    /// The deadline passed before these checkpoints were confirmed.
    #[error("projection checkpoints did not catch up: {}", .0.join(", "))]
    TimedOut(Vec<&'a str>),
}

/// Repeatedly samples committed progress until all selected checkpoints appear
/// at or beyond the required revisions in one sweep. The callback must sample
/// the declared store, tenant, stream, and projection; `None` means no progress
/// has been recorded. Reads share one deadline and cannot advance projections.
/// This is a test observation, not a cross-store transaction or an idle check.
pub async fn wait_for_checkpoints<'a, E, Read>(
    targets: &[Checkpoint<'a>],
    budget: Duration,
    interval: Duration,
    mut read: impl FnMut(&'a str) -> Read,
) -> Result<(), CheckpointError<'a, E>>
where
    Read: Future<Output = Result<Option<u64>, E>>,
{
    let deadline = Instant::now()
        .checked_add(budget)
        .filter(|_| !budget.is_zero() && !interval.is_zero())
        .ok_or(CheckpointError::Invalid)?;
    let mut names = BTreeSet::new();
    if targets
        .iter()
        .any(|target| target.name.is_empty() || !names.insert(target.name))
    {
        return Err(CheckpointError::Invalid);
    }
    let targets: Vec<_> = targets
        .iter()
        .filter(|target| target.revision > 0)
        .collect();
    loop {
        let mut lagging = Vec::new();
        for (index, target) in targets.iter().enumerate() {
            match timeout_at(deadline, async { read(target.name).await }).await {
                Ok(Ok(revision)) if revision.is_some_and(|value| value >= target.revision) => {}
                Ok(Ok(_)) => lagging.push(target.name),
                Ok(Err(error)) => {
                    return Err(CheckpointError::Probe {
                        name: target.name,
                        error,
                    });
                }
                Err(_) => {
                    lagging.extend(targets[index..].iter().map(|target| target.name));
                    return Err(CheckpointError::TimedOut(lagging));
                }
            }
        }
        if lagging.is_empty() {
            return Ok(());
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(CheckpointError::TimedOut(lagging));
        }
        sleep(interval.min(remaining)).await;
        if Instant::now() >= deadline {
            return Err(CheckpointError::TimedOut(lagging));
        }
    }
}
