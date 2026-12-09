//! Case-local, read-only observations of actual PostgreSQL assignments.

use std::fmt::Write;
use std::num::NonZeroUsize;

use raddle_postgres::cluster::{Assignment, Cluster, ClusterError, LEADER_AGENT};
use tokio::time::{Instant, timeout_at};
use uuid::Uuid;

/// Why a leadership observation could not verify its expected assignment.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ObservationError {
    /// The case has used its observation budget. Earlier entries are retained.
    #[error("cluster observation limit reached")]
    Full,
    /// The caller's observation deadline elapsed.
    #[error("cluster observation timed out")]
    TimedOut,
    /// PostgreSQL refused the observation.
    #[error("cluster observation failed")]
    Query(#[source] ClusterError),
    /// The leader row was missing or did not match owner, epoch and liveness.
    #[error("observed leadership did not match")]
    Mismatch,
}

/// Bounded transcript owned by one test case. A failed observation is recorded
/// before returning its error, without replacing earlier evidence.
pub struct ClusterTrace {
    limit: NonZeroUsize,
    entries: Vec<String>,
}

impl ClusterTrace {
    /// Starts an empty trace with an explicit observation limit.
    pub fn new(limit: NonZeroUsize) -> Self {
        Self {
            limit,
            entries: Vec::new(),
        }
    }

    /// Reads assignments through the caller's coordinator by an absolute deadline.
    ///
    /// `observer` labels the test member that owns that coordinator. `expected`
    /// is the exact recorded owner and epoch; a present owner must be live,
    /// while `None` expects a released row at that epoch. A successful result is
    /// an observation only; it cannot authorize a lease or start a task.
    pub async fn expect_leader(
        &mut self,
        step: &str,
        coordinator: &Cluster,
        observer: Uuid,
        expected: (Option<Uuid>, i64),
        deadline: Instant,
    ) -> Result<Assignment, ObservationError> {
        if self.entries.len() == self.limit.get() {
            return Err(ObservationError::Full);
        }
        let mut entry = format!(
            "{} {step}: observer={observer} expected={expected:?}",
            self.entries.len() + 1,
        );
        let result = match timeout_at(deadline, coordinator.assignments(256)).await {
            Ok(Ok(rows)) => {
                for row in &rows {
                    let _ = write!(
                        entry,
                        "\n  {}: owner={:?} epoch={} live={}",
                        row.agent, row.owner, row.epoch, row.live,
                    );
                }
                rows.into_iter()
                    .find(|row| row.agent == LEADER_AGENT)
                    .filter(|row| {
                        (row.owner, row.epoch, row.live)
                            == (expected.0, expected.1, expected.0.is_some())
                    })
                    .ok_or(ObservationError::Mismatch)
            }
            Ok(Err(error)) => Err(ObservationError::Query(error)),
            Err(_) => Err(ObservationError::TimedOut),
        };
        if let Err(error) = &result {
            let _ = write!(entry, "\n  {error}");
        }
        self.entries.push(entry);
        result
    }

    /// Returns payload-free snapshots and failure summaries in observation order.
    pub fn transcript(&self) -> String {
        self.entries.join("\n")
    }
}
