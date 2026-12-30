use std::time::Duration;

use chrono::{DateTime, Utc};
use raddle_policies::{
    AttemptCounters, Direction, DriverError, Execution, ExecutionMode, FailureDisposition,
    PolicyError, PolicyExecutorDriver, Transition,
};
use raddle_postgres::endpoint_policies::{PolicyFault, PolicyRetry, PolicySettlement};
use raddle_postgres::{Claim, Error, Store};
use tokio::sync::watch;
use tracing::Instrument;

use crate::durable::{ClaimOutcome, FaultDelivery, PolicyRegistration, SettledFailure};
use crate::policy::{AttemptFailure, Permit};
use crate::tracking::{ActivityKind, ObservedHandler};
use crate::{Cancellation, DurableEndpoint, EndpointPolicies, MessageContext, TrustedOrigin};

struct Driver<'a> {
    store: &'a Store,
    claim: &'a Claim,
    policies: &'a EndpointPolicies,
    clock: tokio::time::Instant,
    deadline: tokio::time::Instant,
    error: Option<Error>,
    failure: Option<(&'a PolicyRegistration, SettledFailure<'a>)>,
}
impl Driver<'_> {
    async fn defer(&mut self, settlement: PolicySettlement) -> Result<ClaimOutcome, Error> {
        let result = self
            .store
            .settle_policy(self.claim, settlement, Utc::now())
            .await;
        match self.result(result) {
            Ok(()) => Ok(ClaimOutcome::Recoverable),
            Err(_) => self.outcome(),
        }
    }

    fn wall(&self, due: Duration) -> Result<DateTime<Utc>, DriverError> {
        let delay = due.saturating_sub(self.clock.elapsed());
        Utc::now()
            .checked_add_signed(
                chrono::Duration::from_std(delay).map_err(|_| DriverError::Invalid)?,
            )
            .ok_or(DriverError::Invalid)
    }
    fn result<T>(&mut self, result: Result<T, Error>) -> Result<T, DriverError> {
        result.map_err(|error| {
            self.error = Some(error);
            DriverError::Custody
        })
    }
    fn outcome(&mut self) -> Result<ClaimOutcome, Error> {
        match self.error.take() {
            Some(Error::StaleClaim) => Ok(ClaimOutcome::OwnershipLost),
            Some(error) => Err(error),
            None => Err(Error::Invalid("policy driver state failed")),
        }
    }
}
impl PolicyExecutorDriver for Driver<'_> {
    fn recovery_deadline(&self) -> tokio::time::Instant {
        self.deadline
    }

    async fn prepare_cooldown(&mut self, delay: Duration) -> Result<(), DriverError> {
        let result = self
            .store
            .prepare_policy_cooldown(self.claim, delay, Utc::now())
            .await;
        self.result(result)
    }

    async fn transition(&mut self, transition: Transition) -> Result<(), DriverError> {
        let settlement = match transition {
            Transition::QueueAt(due) => PolicySettlement::QueueAt(self.wall(due)?),
            Transition::Discard => PolicySettlement::Discard,
            Transition::DeadLetter { replay_denied } => {
                if replay_denied {
                    PolicySettlement::ReplayDenied
                } else {
                    PolicySettlement::DeadLetter
                }
            }
            Transition::RetryInline => {
                // Executor has already checked explicit replay authorization.
                let result = self.store.policy_rolled_back(self.claim, Utc::now()).await;
                return self.result(result);
            }
            Transition::Retain => return Ok(()),
            _ => return Err(DriverError::Invalid),
        };
        let fault = if matches!(transition, Transition::DeadLetter { .. })
            && let Some((registration, failure)) = self.failure
        {
            self.result(registration.prepare_fault(failure, self.claim.source()))?
        } else {
            None
        };
        let result = self
            .store
            .settle_policy_with_fault(self.claim, settlement, Utc::now(), fault)
            .await;
        self.result(result)
    }
    async fn pause_until(&mut self, until: Duration) -> Result<(), DriverError> {
        let wall = self.wall(until)?;
        let result = self.store.pause_policy(self.claim, wall, Utc::now()).await;
        self.result(result)?;
        let mut admission = self.policies.admission.lock().await;
        admission.paused_until = admission.paused_until.max(until);
        Ok(())
    }
}

impl PolicyRegistration {
    fn prepare_fault(
        &self,
        failure: SettledFailure<'_>,
        sender: &str,
    ) -> Result<Option<PolicyFault>, Error> {
        if let Some(notify) = &self.fault
            && let FaultDelivery::Durable(prepare) = &notify.delivery
            && (notify.is_handler_error)(failure.error)
        {
            return std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                prepare(failure, sender)
            }))
            .map_err(|_| Error::Invalid("policy fault preparation panicked"))?
            .map(Some);
        }
        Ok(None)
    }

    async fn notify_settled(&self, failure: SettledFailure<'_>, timeout: Duration) {
        use futures_util::FutureExt;
        if let Some(notify) = &self.fault
            && let FaultDelivery::BestEffort(publish) = &notify.delivery
        {
            let id = failure.envelope.id();
            let send = std::panic::AssertUnwindSafe(publish(failure)).catch_unwind();
            if !matches!(tokio::time::timeout(timeout, send).await, Ok(Ok(()))) {
                tracing::warn!(message_id = %id, "terminal policy fault interrupted");
            }
        }
    }
}

impl DurableEndpoint {
    pub(crate) async fn process_policy_claim(
        &self,
        claim: Claim,
        shutdown: Cancellation,
    ) -> Result<ClaimOutcome, Error> {
        let policies = self
            .policies
            .as_ref()
            .ok_or(Error::Invalid("missing endpoint policies"))?;
        let mut driver = Driver {
            store: &self.store,
            claim: &claim,
            policies,
            clock: self.started,
            deadline: self.started,
            error: None,
            failure: None,
        };
        let envelope = match claim.envelope() {
            Ok(envelope) => envelope,
            Err(Error::Wire(_)) => return terminal(&mut driver).await,
            Err(error) => return Err(error),
        };
        let Some(registration) = self
            .policy_handlers
            .get(&(envelope.contract().to_owned(), envelope.version()))
        else {
            // Unknown input bypasses ordinary error policies and handler counters.
            let mut unknown = self.unknown.lock().await;
            let original = if let Some(limits) = unknown.tracking_limits() {
                match self
                    .store
                    .unknown_json(&claim, limits.max_bytes, Utc::now())
                    .await
                {
                    Ok(bytes) => bytes,
                    Err(Error::StaleClaim) => return Ok(ClaimOutcome::OwnershipLost),
                    Err(error) => return Err(error),
                }
            } else {
                None
            };
            return match unknown
                .handle_envelope(&mut driver, &envelope, original.as_deref())
                .await
            {
                Ok(_) => Ok(ClaimOutcome::Quarantined),
                Err(_) => driver.outcome(),
            };
        };
        let replay = registration.replay;
        let origin = match TrustedOrigin::authenticated(claim.tenant(), claim.source(), None) {
            Ok(origin) => origin,
            Err(_) => return terminal(&mut driver).await,
        };
        let mut retry: Option<(u64, PolicyError, Option<ObservedHandler>)> = None;
        loop {
            if shutdown.is_cancelled() {
                policies.cancel_probe().await;
                return Ok(ClaimOutcome::Recoverable);
            }
            let now = self.started.elapsed();
            let permit = if self.control.is_paused() {
                Permit::Limited(now)
            } else {
                policies
                    .acquire(&self.name, envelope.contract(), envelope.version(), now)
                    .await
                    .map_err(|_| Error::Invalid("policy admission failed"))?
            };
            let permit = match permit {
                Permit::Granted(permit) => permit,
                Permit::Limited(until) => {
                    if until > self.started.elapsed() && driver.pause_until(until).await.is_err() {
                        return driver.outcome();
                    }
                    return match driver.transition(Transition::QueueAt(until)).await {
                        Ok(()) => Ok(ClaimOutcome::Recoverable),
                        Err(_) => driver.outcome(),
                    };
                }
                Permit::SharedLimited(due) => {
                    return driver.defer(PolicySettlement::RateLimited(due)).await;
                }
                Permit::SharedUnavailable => {
                    // A failed or ambiguous acquisition is not a handler attempt
                    // or a circuit sample. Retain custody with a bounded retry.
                    return driver
                        .defer(PolicySettlement::QueueAt(
                            Utc::now() + chrono::TimeDelta::seconds(1),
                        ))
                        .await;
                }
            };
            let deadline = tokio::time::Instant::now() + self.lease_timeout;
            driver.deadline = deadline;
            let lease = self.lease_timeout + Duration::from_secs(5);
            let admission = if let Some((handling, error, observation)) = retry.take() {
                let expired = SettledFailure {
                    envelope: &envelope,
                    tenant: claim.tenant(),
                    source: &self.name,
                    handling,
                    disposition: FailureDisposition::Expired,
                    error: &*error,
                };
                match self
                    .store
                    .begin_policy_retry_with_fault(
                        &claim,
                        handling,
                        lease,
                        Utc::now(),
                        || shutdown.is_cancelled(),
                        || registration.prepare_fault(expired, claim.source()),
                    )
                    .await
                {
                    Ok(PolicyRetry::Expired) => {
                        drop(permit);
                        if let Some(observation) = observation {
                            observation.outcome(ActivityKind::Failed);
                        }
                        policies.cancel_probe().await;
                        registration
                            .notify_settled(expired, self.lease_timeout)
                            .await;
                        return Ok(ClaimOutcome::FailureRecorded);
                    }
                    Ok(PolicyRetry::Cancelled) => {
                        policies.cancel_probe().await;
                        return Ok(ClaimOutcome::Recoverable);
                    }
                    Ok(PolicyRetry::Started(count)) => Ok(count),
                    Ok(_) => Err(Error::Invalid("unsupported policy retry result")),
                    Err(error) => Err(error),
                }
            } else {
                self.store
                    .begin_policy_attempt(&claim, lease, Utc::now())
                    .await
            };
            let attempts = match admission {
                Ok(attempts) => attempts,
                Err(error) => {
                    policies.cancel_probe().await;
                    return if matches!(error, Error::StaleClaim) {
                        Ok(ClaimOutcome::OwnershipLost)
                    } else {
                        Err(error)
                    };
                }
            };
            let scope = match self.store.policy_execution(&claim, Utc::now()).await {
                Ok(scope) => scope,
                Err(error) => {
                    policies.cancel_probe().await;
                    return if matches!(error, Error::StaleClaim) {
                        Ok(ClaimOutcome::OwnershipLost)
                    } else {
                        Err(error)
                    };
                }
            };
            let mut context = MessageContext::new(origin.clone(), envelope.clone(), Utc::now())
                .with_kafka_coordinates(claim.kafka_coordinates().cloned())
                .with_cancellation(shutdown.child());
            if let Some(bus) = &self.bus {
                context = context.with_bus(bus.clone());
            }
            let span = self.attempt_span(&mut context);
            let tap = self
                .bus
                .as_ref()
                .and_then(|bus| bus.durable_attempt_tap(&self.name, &context));
            let mut observation = None;
            // Never drop this future on shutdown: it owns rollback and Finally.
            let result = (registration.handler)(scope, context, deadline, &claim, &mut |context| {
                observation = context.bus().and_then(|bus| {
                    bus.activity_tracker()
                        .received(&self.name, context, Some(claim.id()))
                });
            })
            .instrument(span)
            .await;
            drop(permit);
            if let Some((event, tap)) = tap {
                event.record(&tap, result.is_ok());
            }
            if matches!(&result, Err(AttemptFailure::Cancelled))
                && matches!(
                    replay,
                    raddle_policies::ReplaySafety::Idempotent
                        | raddle_policies::ReplaySafety::Transactional
                )
                && let Err(error) = self.store.policy_rolled_back(&claim, Utc::now()).await
            {
                policies.cancel_probe().await;
                return if matches!(error, Error::StaleClaim) {
                    Ok(ClaimOutcome::OwnershipLost)
                } else {
                    Err(error)
                };
            }
            match result {
                Ok(()) => {
                    // A committed root remains successful even if shutdown raced
                    // its commit or post-commit flush. No parent replay.
                    if let Some(observation) = observation {
                        observation.outcome(ActivityKind::Succeeded);
                    }
                    policies
                        .record(self.started.elapsed(), None)
                        .await
                        .map_err(|_| Error::Invalid("policy circuit failed"))?;
                    return Ok(ClaimOutcome::Completed);
                }
                Err(AttemptFailure::Cancelled) => {
                    policies.cancel_probe().await;
                    return Ok(ClaimOutcome::Recoverable);
                }
                Err(AttemptFailure::Uncertain(error)) => {
                    // Attempt entry already persisted uncertainty. Do not settle,
                    // authorize replay, or turn this into a circuit sample. A
                    // later real claim/admission operation still reports an
                    // unavailable shared database through its normal error path.
                    policies.cancel_probe().await;
                    tracing::error!(job_id = %claim.id(), error = %error,
                        "policy transaction uncertain; automatic replay blocked pending reconciliation");
                    return Ok(ClaimOutcome::UncertainRetained);
                }
                Err(AttemptFailure::Infrastructure(error)) => {
                    policies.cancel_probe().await;
                    return if matches!(error, Error::StaleClaim) {
                        Ok(ClaimOutcome::OwnershipLost)
                    } else {
                        Err(error)
                    };
                }
                Err(AttemptFailure::InvalidInput) => {
                    policies.cancel_probe().await;
                    return terminal(&mut driver).await;
                }
                Err(AttemptFailure::Application(error)) => {
                    if shutdown.is_cancelled() {
                        policies.cancel_probe().await;
                        return Ok(ClaimOutcome::Recoverable);
                    }
                    if let Some(until) = policies
                        .record(self.started.elapsed(), Some(&*error))
                        .await
                        .map_err(|_| Error::Invalid("policy circuit failed"))?
                        && driver.pause_until(until).await.is_err()
                    {
                        return driver.outcome();
                    }
                    let (sender, mut stop) = watch::channel(false);
                    let execution = Execution {
                        endpoint: &self.name,
                        contract: envelope.contract(),
                        direction: Direction::Handling,
                        attempts: AttemptCounters {
                            handling: attempts,
                            sending: 0,
                        },
                        replay,
                        mode: ExecutionMode::Queued,
                        now: self.started.elapsed(),
                        jitter_sample: jitter(&claim, attempts),
                    };
                    let transition = {
                        // Borrow the decoded failure only while the executor selects
                        // and settles this attempt. Retries never prepare a DLQ body.
                        let mut attempt = Driver {
                            failure: Some((
                                registration,
                                SettledFailure {
                                    envelope: &envelope,
                                    tenant: claim.tenant(),
                                    source: &self.name,
                                    handling: attempts,
                                    disposition: FailureDisposition::DeadLetter,
                                    error: &*error,
                                },
                            )),
                            error: None,
                            ..driver
                        };
                        let result = {
                            let failed = policies.executor.failed(
                                &mut attempt,
                                execution,
                                &*error,
                                &mut stop,
                            );
                            tokio::pin!(failed);
                            tokio::select! {
                            biased;
                            () = shutdown.cancelled() => { sender.send_replace(true); failed.await }
                            result = &mut failed => result,
                            }
                        };
                        driver.error = attempt.error;
                        result
                    };
                    match transition {
                        Ok(Transition::RetryInline) => {
                            // RetryInline has joined rollback and cleared uncertainty.
                            // Keep the typed failure and its observation until admission.
                            if self.grouping.is_none()
                                && let Some(fault) = &registration.fault
                                && fault.enabled
                                && (fault.is_handler_error)(&*error)
                            {
                                retry = Some((attempts, error, observation));
                            }
                            tokio::task::yield_now().await;
                        }
                        Ok(Transition::Retain) => return Ok(ClaimOutcome::Recoverable),
                        Ok(Transition::QueueAt(_)) => {
                            if let Some(observation) = observation {
                                observation.outcome(ActivityKind::RetryScheduled);
                            }
                            return Ok(ClaimOutcome::FailureRecorded);
                        }
                        Ok(terminal @ (Transition::Discard | Transition::DeadLetter { .. })) => {
                            if let Some(observation) = observation {
                                observation.outcome(ActivityKind::Failed);
                            }
                            // The fenced terminal transaction has committed. Keep the
                            // notification outside both the policy and business retries.
                            registration
                                .notify_settled(
                                    SettledFailure {
                                        envelope: &envelope,
                                        tenant: claim.tenant(),
                                        source: &self.name,
                                        handling: attempts,
                                        disposition: if terminal == Transition::Discard {
                                            FailureDisposition::Discard
                                        } else {
                                            FailureDisposition::DeadLetter
                                        },
                                        error: &*error,
                                    },
                                    self.lease_timeout,
                                )
                                .await;
                            return Ok(ClaimOutcome::FailureRecorded);
                        }
                        Ok(_) => return Ok(ClaimOutcome::FailureRecorded),
                        Err(_) => return driver.outcome(),
                    }
                }
            }
        }
    }
}

async fn terminal(driver: &mut Driver<'_>) -> Result<ClaimOutcome, Error> {
    match driver
        .transition(Transition::DeadLetter {
            replay_denied: false,
        })
        .await
    {
        Ok(()) => Ok(ClaimOutcome::Quarantined),
        Err(_) => driver.outcome(),
    }
}

// Stable per-delivery/attempt mixing; not cryptographic randomness or identity.
fn jitter(claim: &Claim, attempt: u64) -> u64 {
    claim
        .id()
        .as_bytes()
        .iter()
        .fold(attempt.wrapping_mul(0x9e3779b97f4a7c15), |state, byte| {
            state.rotate_left(7) ^ u64::from(*byte)
        })
}
