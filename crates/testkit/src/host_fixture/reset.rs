use std::error::Error;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use raddle::SubscriptionName;
use raddle_host::Host;
use tokio::time::{Instant, timeout_at};

use super::{FixtureError, with_host};

type ParticipantError = Box<dyn Error + Send + Sync>;
type ResetFuture = Pin<Box<dyn Future<Output = Result<(), ParticipantError>> + Send>>;

struct Participant {
    name: SubscriptionName,
    clear: Box<dyn Fn() -> ResetFuture + Send + Sync>,
}

/// A fresh, stopped test host with explicitly enrolled disposable resources.
///
/// The fixture owns the unstarted host, so reset cannot overlap its workers.
/// The caller must previously stop and join any other producers or workers
/// using these resources, drain their leases, and use disposable databases
/// and queues only. Enrollment never discovers other stores or tenants.
pub struct DisposableHost {
    host: Host,
    participants: Vec<Participant>,
}

impl DisposableHost {
    /// Wraps an assembled test host before any of its services start.
    pub fn new(host: Host) -> Self {
        Self {
            host,
            participants: Vec::new(),
        }
    }

    /// Enrolls a named scoped clear operation that can safely run more than once.
    /// The closure should call the provider's existing, independently committed
    /// operation and retain its disposable database/tenant/queue confirmation.
    pub fn register_reset<F, Fut, E>(
        &mut self,
        name: &str,
        clear: F,
    ) -> Result<&mut Self, ResetError>
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), E>> + Send + 'static,
        E: Error + Send + Sync + 'static,
    {
        let name = SubscriptionName::try_new(name).map_err(|_| ResetError::InvalidName)?;
        if self
            .participants
            .iter()
            .any(|participant| participant.name == name)
        {
            return Err(ResetError::Duplicate(name));
        }
        self.participants.push(Participant {
            name,
            clear: Box::new(move || {
                let clear = clear();
                Box::pin(async move {
                    clear
                        .await
                        .map_err(|error| Box::new(error) as ParticipantError)
                })
            }),
        });
        Ok(self)
    }

    /// Clears the declared participants in enrollment order under one budget.
    ///
    /// Stops at the first failure or timeout and identifies that participant.
    /// Earlier clears can have committed; later participants haven't started.
    /// A timeout drops the provider operation, so its commit may be unknown.
    /// Retry with a fresh budget after fixing the cause; enrolled clears must be
    /// idempotent. There is no cross-provider transaction.
    pub async fn reset(&mut self, budget: Duration) -> Result<(), ResetError> {
        let deadline = Instant::now()
            .checked_add(budget)
            .filter(|_| !budget.is_zero())
            .ok_or(ResetError::InvalidBudget)?;
        for participant in &self.participants {
            if Instant::now() >= deadline {
                return Err(ResetError::TimedOut(participant.name.clone()));
            }
            timeout_at(deadline, async { (participant.clear)().await })
                .await
                .map_err(|_| ResetError::TimedOut(participant.name.clone()))?
                .map_err(|source| ResetError::Participant {
                    name: participant.name.clone(),
                    source,
                })?;
        }
        Ok(())
    }

    /// Starts the fixture through the usual host boundary and joins its shutdown.
    /// A subsequent reset requires a fresh fixture over the stopped resources.
    pub async fn run<Ready, Output, E, Case>(
        self,
        budget: Duration,
        ready: impl Future<Output = Result<Ready, E>>,
        case: impl FnOnce(Ready) -> Case,
    ) -> Result<Output, FixtureError<E>>
    where
        Case: Future<Output = Result<Output, E>>,
    {
        with_host(self.host, budget, ready, case).await
    }
}

/// Failure of a declared disposable host reset.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ResetError {
    /// Participants require a valid native identifier.
    #[error("invalid disposable reset participant name")]
    InvalidName,
    /// The participant name already exists in this fixture.
    #[error("duplicate disposable reset participant {0}")]
    Duplicate(SubscriptionName),
    /// No work starts without a positive, representable deadline.
    #[error("disposable reset requires a valid positive time budget")]
    InvalidBudget,
    /// The provider operation could not confirm success within the deadline.
    #[error("disposable reset timed out at participant {0}")]
    TimedOut(SubscriptionName),
    /// One participant refused or failed its own operation.
    #[error("disposable reset failed at participant {name}")]
    Participant {
        /// Name assigned by the fixture, independent of provider credentials.
        name: SubscriptionName,
        /// Provider failure for callers that need to inspect it.
        #[source]
        source: ParticipantError,
    },
}
