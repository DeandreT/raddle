use std::{fmt::Write, time::Duration};

use raddle_postgres::cluster::{Assignment, LEADER_AGENT};
use tokio::time::timeout;
use uuid::Uuid;

use super::FixtureNode;

/// Ordered snapshots from independent fixture members, including the failed
/// observation. Retain these in the test output when an assertion fails.
#[derive(Default)]
pub(super) struct PlacementTrace(Vec<String>);

impl PlacementTrace {
    pub(super) fn note(&mut self, event: &str) {
        self.0.push(format!("{} {event}", self.0.len() + 1));
    }

    pub(super) fn transcript(&self) -> String {
        self.0.join("\n")
    }

    pub(super) async fn expect_leader(
        &mut self,
        step: &str,
        observer: &FixtureNode,
        expected: (Option<Uuid>, i64),
        deadline: Duration,
    ) -> Result<Assignment, String> {
        let mut event = format!(
            "{step}: observer={} expected={expected:?}",
            observer.node.instance()
        );
        match timeout(deadline, observer.cluster.assignments(32)).await {
            Ok(Ok(rows)) => {
                for row in &rows {
                    write!(
                        &mut event,
                        "\n  {}: owner={:?} epoch={} live={}",
                        row.agent, row.owner, row.epoch, row.live
                    )
                    .unwrap();
                }
                if let Some(leader) = rows.into_iter().find(|row| row.agent == LEADER_AGENT)
                    && (leader.owner, leader.epoch, leader.live)
                        == (expected.0, expected.1, expected.0.is_some())
                {
                    self.note(&event);
                    return Ok(leader);
                }
                event.push_str("\n  leadership did not match");
            }
            Ok(Err(error)) => {
                write!(&mut event, "\n  PostgreSQL observation failed: {error}").unwrap()
            }
            Err(_) => write!(&mut event, "\n  observation exceeded {deadline:?}").unwrap(),
        }
        self.note(&event);
        Err(self.transcript())
    }
}
