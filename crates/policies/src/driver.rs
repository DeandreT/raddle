use std::error::Error;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::time::Duration;

use futures_util::FutureExt;
use tokio::sync::watch;

use crate::{Action, AttemptCounters, Direction, PolicySet, ReplaySafety, Step};

/// Errors never include message content, keys, or formatted handler errors.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum DriverError {
    /// An application recovery action failed for this delivery. Its effects may
    /// be uncertain. Use Custody or Invalid for infrastructure failures instead.
    #[error("application recovery failed")]
    RecoveryFailed,
    /// Driver has no active claim, is full, or cannot preserve custody.
    #[error("endpoint custody transition failed")]
    Custody,
    /// Invalid policy counters, duration overflow, or unsupported configuration.
    #[error("invalid endpoint policy state")]
    Invalid,
}

/// Inline calls cannot silently discard, queue, or dead-letter caller-owned work.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExecutionMode {
    /// Queue owns the work and applies all selected recovery actions.
    Queued,
    /// Only immediate and cooldown recovery applies; other actions stop.
    Inline,
}

/// Driver-bound recovery context. Attempt counts include the original call.
pub struct Execution<'a> {
    /// Configured endpoint, not a message-provided URI.
    pub endpoint: &'a str,
    /// Stable message contract name.
    pub contract: &'a str,
    /// Selects independent sending versus handling policies.
    pub direction: Direction,
    /// Observed attempt counts, preserved across scheduling/requeue.
    pub attempts: AttemptCounters,
    /// Explicit caller authorization for repeated effects.
    pub replay: ReplaySafety,
    /// Whether custody belongs to a queue or the inline caller.
    pub mode: ExecutionMode,
    /// Monotonic clock value for driver scheduling.
    pub now: Duration,
    /// Rule-wide jitter sample; source ownership belongs to the application.
    pub jitter_sample: u64,
}

/// Atomic custody operation performed by an actual endpoint driver.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum Transition {
    /// Retain the current claim for another inline attempt.
    RetryInline,
    /// Release the active claim at the queue tail, due at this time.
    QueueAt(Duration),
    /// Terminal discard, without dead-letter retention.
    Discard,
    /// Terminal quarantine. Unsafe replay refusal is separately classified.
    DeadLetter {
        /// The application did not authorize repeating effects.
        replay_denied: bool,
    },
    /// Shutdown leaves work recoverable and does not advance terminal state.
    Retain,
    /// Inline policy stopped; propagate original error to the caller.
    StopInline,
}

/// Real custody boundary. Implementations must be atomic per active delivery:
/// failed transitions keep that delivery recoverable, never acknowledge it.
/// Pauses are endpoint-local and must not discard unsent/unhandled work.
pub trait PolicyExecutorDriver: Send {
    /// Limit for a queued recovery callback, never for a custody transition.
    /// Drivers with an expiring attempt should supply its absolute deadline.
    fn recovery_deadline(&self) -> tokio::time::Instant {
        tokio::time::Instant::now() + Duration::from_secs(60)
    }

    /// Records an authorized retry after any repair succeeds, before the
    /// interruptible wait. Volatile drivers need no durable checkpoint.
    fn prepare_cooldown(
        &mut self,
        _delay: Duration,
    ) -> impl Future<Output = Result<(), DriverError>> + Send {
        std::future::ready(Ok(()))
    }

    /// Atomically changes the active delivery's custody state.
    fn transition(
        &mut self,
        transition: Transition,
    ) -> impl Future<Output = Result<(), DriverError>> + Send;
    /// Pauses admission, not cancellation of unrelated endpoint tasks.
    fn pause_until(
        &mut self,
        until: Duration,
    ) -> impl Future<Output = Result<(), DriverError>> + Send;
}

/// An immutable policy selector and executable recovery driver.
/// Never invokes application handlers or silently repeats side effects itself.
pub struct PolicyExecutor {
    policies: PolicySet,
}
impl PolicyExecutor {
    /// Takes ownership so startup configuration cannot change underneath work.
    pub fn new(policies: PolicySet) -> Self {
        Self { policies }
    }

    /// The same configured selector used during execution, without running rules.
    pub fn policies(&self) -> &PolicySet {
        &self.policies
    }

    /// Executes the selected policy. A closed stop channel is also shutdown.
    /// Cancellation interrupts cooldown and retains custody without a failure.
    pub async fn failed<D: PolicyExecutorDriver>(
        &self,
        driver: &mut D,
        context: Execution<'_>,
        error: &(dyn Error + Send + Sync + 'static),
        stop: &mut watch::Receiver<bool>,
    ) -> Result<Transition, DriverError> {
        if stopped(stop) {
            driver.transition(Transition::Retain).await?;
            return Ok(Transition::Retain);
        }
        let terminal = || {
            context.direction == Direction::Handling
                && self.policies.is_terminal(context.contract, error)
        };
        let plan = if context.mode == ExecutionMode::Inline && terminal() {
            None
        } else {
            self.policies
                .select(context.direction, context.endpoint, context.contract, error)
        };
        let attempt = context.attempts.get(context.direction);
        let authorized = context.replay.permits(context.direction);
        if context.mode == ExecutionMode::Inline {
            let run = async {
                let Some(plan) = plan else {
                    return Ok(Transition::StopInline);
                };
                let delay = plan
                    .apply_inline(error, attempt, context.jitter_sample, authorized)
                    .await?;
                let Some(delay) = delay else {
                    return Ok(Transition::StopInline);
                };
                if !delay.is_zero() {
                    tokio::time::sleep_until(cooldown_deadline(delay)?).await;
                }
                Ok(Transition::RetryInline)
            };
            let transition = tokio::select! {
                biased;
                _ = wait_for_stop(stop) => Transition::Retain,
                result = run => match result {
                    Ok(transition) => transition,
                    Err(error) => {
                        driver.transition(Transition::Retain).await?;
                        return Err(error);
                    }
                }
            };
            driver.transition(transition).await?;
            return Ok(transition);
        }
        let step = match plan {
            Some(plan) => plan
                .step(attempt, context.jitter_sample)
                .map_err(|_| DriverError::Invalid)?,
            None => Step::new(Action::DeadLetter),
        };
        let repeats = matches!(
            step.action,
            Action::Immediate | Action::Cooldown(_) | Action::Requeue | Action::Schedule(_)
        );
        // Replace the entire retry step, including its repair and pause. A
        // selected discard or dead letter keeps its own settlement behavior.
        let (step, plan) = if repeats && terminal() {
            (Step::new(Action::DeadLetter), None)
        } else if repeats && !authorized {
            let transition = Transition::DeadLetter {
                replay_denied: true,
            };
            driver.transition(transition).await?;
            return Ok(transition);
        } else {
            (step, plan)
        };
        if let Some(recovery) = plan.and_then(|plan| plan.recovery(attempt)) {
            let deadline = driver.recovery_deadline();
            let repair = async {
                if context.direction == Direction::Sending {
                    return recovery.run(error).await;
                }
                // Polling run constructs the application future too. Catch only
                // the repair, never the driver's custody transitions.
                AssertUnwindSafe(async { recovery.run(error).await })
                    .catch_unwind()
                    .await
                    .unwrap_or(Err(DriverError::RecoveryFailed))
            };
            let result = tokio::select! {
                biased;
                _ = wait_for_stop(stop) => {
                    driver.transition(Transition::Retain).await?;
                    return Ok(Transition::Retain);
                }
                _ = tokio::time::sleep_until(deadline) => None,
                result = repair, if tokio::time::Instant::now() < deadline => Some(result),
            };
            match result {
                Some(Ok(())) => {}
                None | Some(Err(DriverError::RecoveryFailed)) => {
                    // The handler's rollback cannot roll back a repair. Leave
                    // durable uncertainty intact and interrupt volatile custody.
                    driver.transition(Transition::Retain).await?;
                    tracing::error!(
                        endpoint = context.endpoint,
                        attempt,
                        timed_out = result.is_none(),
                        "application recovery interrupted; original retained for reconciliation"
                    );
                    return Ok(Transition::Retain);
                }
                Some(Err(error)) => {
                    driver.transition(Transition::Retain).await?;
                    return Err(error);
                }
            }
        }
        if let Some(pause) = step.pause {
            driver
                .pause_until(context.now.checked_add(pause).ok_or(DriverError::Invalid)?)
                .await?;
        }
        if let Action::Cooldown(delay) = step.action {
            let deadline = cooldown_deadline(delay)?;
            driver.prepare_cooldown(delay).await?;
            tokio::select! {
                biased;
                _ = wait_for_stop(stop) => { driver.transition(Transition::Retain).await?; return Ok(Transition::Retain); }
                _ = tokio::time::sleep_until(deadline) => {}
            }
        }
        if stopped(stop) {
            driver.transition(Transition::Retain).await?;
            return Ok(Transition::Retain);
        }
        let transition = match step.action {
            Action::Immediate | Action::Cooldown(_) => Transition::RetryInline,
            Action::Requeue => Transition::QueueAt(context.now),
            Action::Schedule(delay) => {
                Transition::QueueAt(context.now.checked_add(delay).ok_or(DriverError::Invalid)?)
            }
            Action::Discard => Transition::Discard,
            Action::DeadLetter => Transition::DeadLetter {
                replay_denied: false,
            },
        };
        driver.transition(transition).await?;
        Ok(transition)
    }
}

fn cooldown_deadline(delay: Duration) -> Result<tokio::time::Instant, DriverError> {
    tokio::time::Instant::now()
        .checked_add(delay)
        .ok_or(DriverError::Invalid)
}

pub(crate) fn stopped(stop: &watch::Receiver<bool>) -> bool {
    *stop.borrow() || stop.has_changed().is_err()
}

pub(crate) async fn wait_for_stop(stop: &mut watch::Receiver<bool>) {
    loop {
        if stopped(stop) || stop.changed().await.is_err() {
            return;
        }
    }
}
