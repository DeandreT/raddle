//! Test-owned hosts and bounded observation of application readiness.

use std::future::Future;
use std::time::Duration;

use raddle_host::{Host, HostError};
use tokio::sync::watch;
use tokio::time::{Instant, timeout_at};

#[cfg(feature = "postgres-agent-fixtures")]
mod postgres_agent;
mod reset;

#[cfg(feature = "postgres-agent-fixtures")]
pub use postgres_agent::register_postgres_agent_fixture;
pub use reset::{DisposableHost, ResetError};

/// A fixture stopped before it could run the case to completion.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum FixtureError<E> {
    /// The readiness and case budget must be finite and positive.
    #[error("host fixture requires a valid positive time budget")]
    InvalidBudget,
    /// The application's readiness check was refused.
    #[error("host readiness failed: {0}")]
    Readiness(E),
    /// The application's readiness check did not finish in time.
    #[error("host fixture timed out waiting for readiness")]
    ReadinessTimeout,
    /// The application case reported failure.
    #[error("host case failed: {0}")]
    Case(E),
    /// The case ran out of the time left after readiness.
    #[error("host fixture timed out running the case")]
    CaseTimeout,
    /// The host exited successfully before the case finished.
    #[error("host exited before the fixture finished")]
    StoppedEarly,
    /// Host supervision failed during startup, execution or joined shutdown.
    #[error(transparent)]
    Host(#[from] HostError),
}

/// Runs a fresh application-owned host and test case under one deadline.
///
/// The caller supplies a real readiness check (for example, a service's bound
/// address or an acknowledged dependency probe). The case does not start until
/// that check succeeds. On return the fixture has requested shutdown and
/// awaited `Host::run`, using the host's existing shutdown grace. Host failure
/// takes precedence over a case error. Dropping or unwinding the entire fixture
/// instead aborts its host tasks through the host's ordinary drop behavior.
pub async fn with_host<Ready, Output, E, Case>(
    host: Host,
    budget: Duration,
    ready: impl Future<Output = Result<Ready, E>>,
    case: impl FnOnce(Ready) -> Case,
) -> Result<Output, FixtureError<E>>
where
    Case: Future<Output = Result<Output, E>>,
{
    let deadline = Instant::now()
        .checked_add(budget)
        .filter(|_| !budget.is_zero())
        .ok_or(FixtureError::InvalidBudget)?;
    let handle = host.handle();
    let run = host.run();
    tokio::pin!(run);
    let result = tokio::select! {
        biased;
        ended = &mut run => return Err(ended.err().map_or(FixtureError::StoppedEarly, FixtureError::Host)),
        result = async {
            let ready = timeout_at(deadline, ready)
                .await
                .map_err(|_| FixtureError::ReadinessTimeout)?
                .map_err(FixtureError::Readiness)?;
            if Instant::now() >= deadline {
                return Err(FixtureError::CaseTimeout);
            }
            timeout_at(deadline, async { case(ready).await })
                .await
                .map_err(|_| FixtureError::CaseTimeout)?
                .map_err(FixtureError::Case)
        } => result,
    };
    handle.shutdown();
    run.await?;
    result
}

/// Why a state predicate was not satisfied, with the last available sample.
#[derive(Debug, thiserror::Error)]
pub enum StateWaitError<T> {
    /// No matching value was seen before the caller's deadline.
    #[error("state did not match before the deadline")]
    TimedOut(T),
    /// The producer closed before publishing a matching value.
    #[error("state source closed before a match")]
    Closed(T),
}

/// Waits for the first observable matching state, including the current state.
///
/// As with a Tokio watch channel, fast updates may coalesce. When an exact
/// transition is important, hold the producer at that transition until the
/// case observes it.
pub async fn wait_for_state<T: Clone>(
    reports: &mut watch::Receiver<T>,
    deadline: Instant,
    matches: impl FnMut(&T) -> bool,
) -> Result<T, StateWaitError<T>> {
    let changed = async { reports.wait_for(matches).await.map(|state| state.clone()) };
    match timeout_at(deadline, changed).await {
        Ok(Ok(state)) => Ok(state),
        Ok(Err(_)) => Err(StateWaitError::Closed(reports.borrow().clone())),
        Err(_) => Err(StateWaitError::TimedOut(reports.borrow().clone())),
    }
}

/// Like [`wait_for_state`], with an explicit cancellation signal. Returns
/// `Ok(None)` on cancellation, which takes precedence if both are ready.
pub async fn wait_for_state_until_cancelled<T: Clone>(
    reports: &mut watch::Receiver<T>,
    deadline: Instant,
    matches: impl FnMut(&T) -> bool,
    cancelled: impl Future<Output = ()>,
) -> Result<Option<T>, StateWaitError<T>> {
    tokio::select! {
        biased;
        () = cancelled => Ok(None),
        result = wait_for_state(reports, deadline, matches) => result.map(Some),
    }
}
