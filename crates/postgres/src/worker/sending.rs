use std::collections::BTreeMap;
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use raddle::transport::{Transport, TransportError};
use raddle_policies::{Action, CircuitAdmission, CircuitBreaker, Direction, PolicySet};
use tokio::{
    sync::{Mutex, watch},
    time::Instant,
};

use crate::{Claim, Error, FailureDisposition, OutboxWorker};

/// Sender rules and optional fallback circuits for finite outbox destinations.
/// Circuits and endpoint pauses are local to the configured worker. Retry
/// deadlines and terminal decisions are retained in PostgreSQL.
pub struct SendingPolicies {
    rules: PolicySet,
    endpoints: BTreeMap<String, Mutex<Endpoint>>,
    clock: Instant,
}

pub(super) struct Endpoint {
    circuit: Option<CircuitBreaker>,
    paused_until: Duration,
}

impl SendingPolicies {
    /// Freezes a set of rules. Matching endpoint rules precede global rules;
    /// message handling rules are ignored.
    pub fn new(rules: PolicySet) -> Self {
        Self {
            rules,
            endpoints: BTreeMap::new(),
            clock: Instant::now(),
        }
    }

    /// Enrolls one configured destination and its dedicated optional fallback circuit.
    pub fn register(&mut self, alias: &str, circuit: Option<CircuitBreaker>) -> Result<(), Error> {
        raddle::SubscriptionName::try_new(alias)
            .map_err(|_| Error::Invalid("invalid sender destination"))?;
        if self.endpoints.len() >= 256 || self.endpoints.contains_key(alias) {
            return Err(Error::Invalid(
                "duplicate sender destination or capacity exceeded",
            ));
        }
        self.endpoints.insert(
            alias.into(),
            Mutex::new(Endpoint {
                circuit,
                paused_until: Duration::ZERO,
            }),
        );
        Ok(())
    }

    pub(super) fn endpoint(&self, name: &str) -> Option<&Mutex<Endpoint>> {
        self.endpoints.get(name)
    }
}

struct SendGuard<'a>(&'a mut Endpoint);

impl Drop for SendGuard<'_> {
    fn drop(&mut self) {
        if let Some(circuit) = &mut self.0.circuit {
            circuit.cancel_probe();
        }
    }
}

fn due_at(now: DateTime<Utc>, delay: Duration) -> Result<DateTime<Utc>, Error> {
    now.checked_add_signed(
        TimeDelta::from_std(delay).map_err(|_| Error::Invalid("invalid sending delay"))?,
    )
    .ok_or(Error::Invalid("sending deadline overflow"))
}

impl<T: Transport> OutboxWorker<T> {
    pub(super) async fn publish_with_policy(
        &self,
        policies: &SendingPolicies,
        endpoint: &Mutex<Endpoint>,
        claim: &Claim,
        mut shutdown: Option<watch::Receiver<bool>>,
        database_clock: bool,
    ) -> Result<(), Error> {
        // Serialize only this opt-in destination. A claim that cannot enter
        // the sender returns to custody without consuming an attempt.
        let Ok(mut endpoint) = endpoint.try_lock() else {
            let now = self.outbox_clock(database_clock).await?;
            return self
                .store
                .release_unsent(claim, Some(due_at(now, Duration::from_millis(10))?))
                .await;
        };
        let elapsed = policies.clock.elapsed();
        let parked = if endpoint.paused_until > elapsed {
            Some(endpoint.paused_until)
        } else if let Some(circuit) = &mut endpoint.circuit
            && let CircuitAdmission::Paused(until) = circuit.admission(elapsed)
        {
            Some(until)
        } else {
            None
        };
        if let Some(until) = parked {
            let now = self.outbox_clock(database_clock).await?;
            return self
                .store
                .release_unsent(claim, Some(due_at(now, until.saturating_sub(elapsed))?))
                .await;
        }
        let guard = SendGuard(&mut endpoint);
        let Ok(envelope) = claim.envelope() else {
            let now = self.outbox_clock(database_clock).await?;
            return self
                .store
                .fail(
                    claim,
                    FailureDisposition::Reject,
                    self.policy,
                    "invalid-envelope",
                    now,
                )
                .await;
        };
        let publish = async {
            tokio::time::timeout(
                self.policy.timeout(),
                self.transport
                    .publish_scoped(claim.destination(), Some(claim.tenant()), &envelope),
            )
            .await
            .unwrap_or(Err(TransportError::Transient))
        };
        let outcome = if let Some(shutdown) = &mut shutdown {
            tokio::select! {
                biased;
                _ = shutdown.wait_for(|stopping| *stopping) => None,
                result = publish => Some(result),
            }
            .filter(|result| {
                result.is_ok() || (!*shutdown.borrow() && shutdown.has_changed().is_ok())
            })
        } else {
            Some(publish.await)
        };
        let Some(result) = outcome else {
            return self.store.release_interrupted_send(claim).await;
        };
        let now = self.outbox_clock(database_clock).await?;
        let elapsed = policies.clock.elapsed();
        if let Err(error) = &result
            && let Some(plan) =
                policies
                    .rules
                    .select(Direction::Sending, claim.destination(), "", error)
        {
            let sample = (claim.id().as_u128() >> 64) as u64;
            let step = plan
                .step(claim.attempts as u64, sample)
                .map_err(|_| Error::Invalid("invalid sending attempt"))?;
            if let Some(pause) = step.pause {
                // Validate before changing local state or durable custody.
                due_at(now, pause)?;
                guard.0.paused_until = elapsed
                    .checked_add(pause)
                    .ok_or(Error::Invalid("sending pause overflow"))?;
            }
            let (status, due) = match step.action {
                Action::Discard => ("discarded", now),
                Action::DeadLetter => ("dead", now),
                _ if claim.attempts >= claim.max_attempts => ("dead", now),
                Action::Immediate | Action::Requeue => ("ready", now),
                Action::Cooldown(delay) | Action::Schedule(delay) => ("ready", due_at(now, delay)?),
                _ => return Err(Error::Invalid("unsupported sending policy action")),
            };
            let changed = sqlx::query(
                "UPDATE raddle_jobs SET status=$4,available_at=$5,last_error=$6,owner=NULL,lease_until=NULL
                 WHERE id=$1 AND owner=$2 AND generation=$3 AND kind='remote'
                   AND status='active' AND lease_until>$7",
            )
            .bind(claim.id).bind(claim.owner).bind(claim.generation).bind(status)
            .bind(due).bind(failure_code(error)).bind(now)
            .execute(&self.store.pool).await?;
            return if changed.rows_affected() == 1 {
                Ok(())
            } else {
                Err(Error::StaleClaim)
            };
        }
        if let Some(circuit) = &mut guard.0.circuit {
            circuit
                .record(
                    elapsed,
                    result.as_ref().err().map(|error| error as _),
                    false,
                )
                .map_err(|_| Error::Invalid("sending circuit deadline overflow"))?;
        }
        match result {
            Ok(()) => self.store.complete(claim, now).await,
            Err(error) => {
                let disposition = match error {
                    TransportError::Rejected
                    | TransportError::Unroutable
                    | TransportError::Oversized => FailureDisposition::Reject,
                    _ => FailureDisposition::Retry,
                };
                self.store
                    .fail(claim, disposition, self.policy, failure_code(&error), now)
                    .await
            }
        }
    }
}

fn failure_code(error: &TransportError) -> &'static str {
    match error {
        TransportError::Rejected => "publish-rejected",
        TransportError::Unroutable => "publish-unroutable",
        TransportError::Oversized => "publish-oversized",
        _ => "publish-transient",
    }
}
