//! Bounded arrange, act, and assert phases around an application-owned fixture.

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::future::Future;
use std::time::Duration;

use raddle::wire::Envelope;
use tokio::time::{Instant, timeout_at};
use uuid::Uuid;

pub use crate::case_events::{CaseEvent, CaseEvents, CaseEventsError};

/// Phase in which a scenario reached its deadline.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Phase {
    /// The fixture was being arranged.
    Given,
    /// Application behavior was still running.
    When,
    /// Assertions or their observations were still running.
    Then,
}

/// Independent assertions made by a single scenario.
#[derive(Debug, Default)]
pub struct Checks {
    failures: Vec<String>,
}

impl Checks {
    /// Records a failed condition and allows remaining checks to run.
    pub fn require(&mut self, condition: bool, description: impl Into<String>) {
        if !condition {
            self.failures.push(description.into());
        }
    }

    /// Compares an unordered collection by key, including duplicate counts.
    ///
    /// Only keys appear in the failure, in their `Ord` order. Values and their
    /// iteration order are not compared; choose a composite key if needed.
    pub fn keys<T, K>(
        &mut self,
        description: &str,
        actual: impl IntoIterator<Item = T>,
        key: impl FnMut(T) -> K,
        expected: impl IntoIterator<Item = K>,
    ) where
        K: Debug + Ord,
    {
        let mut difference = BTreeMap::<K, (usize, usize)>::new();
        for key in actual.into_iter().map(key) {
            difference.entry(key).or_default().0 += 1;
        }
        for key in expected {
            difference.entry(key).or_default().1 += 1;
        }
        for (key, (actual, expected)) in difference {
            if actual != expected {
                self.failures.push(format!(
                    "{description}: key {key:?}: expected {expected}, observed {actual}"
                ));
            }
        }
    }

    /// Requires a refusal of the expected kind without formatting the reply or error.
    pub fn refused<T, E>(
        &mut self,
        description: &str,
        result: &Result<T, E>,
        matches: impl FnOnce(&E) -> bool,
    ) {
        let reason = match result {
            Ok(_) => "succeeded instead of refusing",
            Err(error) if matches(error) => return,
            Err(_) => "refused with a different error",
        };
        self.failures.push(format!("{description}: {reason}"));
    }

    /// Requires an explicit correlation, distinguishing absence from mismatch.
    pub fn correlated(&mut self, envelope: &Envelope, expected: Uuid) {
        match envelope.correlation_id() {
            None => self.failures.push("message correlation is missing".into()),
            Some(actual) if actual != expected => {
                self.failures
                    .push("message correlation does not match".into());
            }
            Some(_) => {}
        }
    }
}

/// A fixture, action, deadline, or assertion failure.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ScenarioError<E> {
    /// A positive duration representable by the runtime clock is required.
    #[error("scenario requires a valid positive time budget")]
    InvalidBudget,
    /// The application could not arrange this fixture.
    #[error("Given failed: {0}")]
    Given(E),
    /// The action could not produce an outcome to assert against.
    #[error("When failed: {0}")]
    When(E),
    /// The shared time budget expired in a named phase.
    #[error("scenario timed out during {0:?}")]
    TimedOut(Phase),
    /// Every failed assertion, in the order the test recorded it.
    #[error("scenario assertions failed: {}", .0.join("; "))]
    Assertions(Vec<String>),
}

/// Executes one scenario in order under one cooperative deadline.
///
/// The fixture and observations are application-owned: tests may call real
/// handlers or await a committed read model in `then`. To test a refused
/// command, return its refusal as the outcome of `when` so `then` can examine
/// it. On timeout the current phase future is dropped; separately started host
/// tasks and any already-committed effects remain under the fixture's control.
pub async fn run<Fixture, Outcome, E, Act, Assert>(
    budget: Duration,
    given: impl Future<Output = Result<Fixture, E>>,
    when: impl FnOnce(Fixture) -> Act,
    then: impl FnOnce(Outcome) -> Assert,
) -> Result<(), ScenarioError<E>>
where
    Act: Future<Output = Result<Outcome, E>>,
    Assert: Future<Output = Checks>,
{
    let deadline = Instant::now()
        .checked_add(budget)
        .filter(|_| !budget.is_zero())
        .ok_or(ScenarioError::InvalidBudget)?;

    let fixture = timeout_at(deadline, given)
        .await
        .map_err(|_| ScenarioError::TimedOut(Phase::Given))?
        .map_err(ScenarioError::Given)?;
    if Instant::now() >= deadline {
        return Err(ScenarioError::TimedOut(Phase::When));
    }
    let outcome = timeout_at(deadline, async { when(fixture).await })
        .await
        .map_err(|_| ScenarioError::TimedOut(Phase::When))?
        .map_err(ScenarioError::When)?;
    if Instant::now() >= deadline {
        return Err(ScenarioError::TimedOut(Phase::Then));
    }
    let checks = timeout_at(deadline, async { then(outcome).await })
        .await
        .map_err(|_| ScenarioError::TimedOut(Phase::Then))?;

    if checks.failures.is_empty() {
        Ok(())
    } else {
        Err(ScenarioError::Assertions(checks.failures))
    }
}
