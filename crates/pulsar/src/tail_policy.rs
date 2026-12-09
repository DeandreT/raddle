use std::collections::BTreeMap;
use std::future::{Future, pending};
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use futures_util::FutureExt;
use raddle::wire::{Envelope, WireError, WireMessage};
use raddle_messaging::{
    BoxFuture, Cancellation, DurableEndpoint, EndpointPolicies, MessageContext, TrustedOrigin,
};
use raddle_policies::{Action, Direction, PolicyError, PolicySet, ReplaySafety};
use raddle_postgres::{Delivery, DeliveryKind, Store};
use tokio::time::{Instant, sleep_until};
use uuid::Uuid;

use crate::Tail;

/// Error from the hosted policy path, independent of application disposition.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum TailPolicyError {
    /// Broker-side reader failure. A new attachment would start at latest.
    #[error("Pulsar hot-tail reader failed")]
    Reader(#[from] crate::Error),
    /// The wire body did not match its registered contract.
    #[error("invalid hot-tail envelope")]
    Decode(#[from] WireError),
    /// No handler is registered for this input.
    #[error("no configured hot-tail handler")]
    Unhandled,
    /// The configured endpoint, bounds, or policy is invalid.
    #[error("invalid hot-tail policy configuration or timing")]
    Configuration,
    /// The PostgreSQL intake failed; no stored fault is inferred.
    #[error("hot-tail inbox admission was not confirmed")]
    Storage(#[from] raddle_postgres::Error),
}

#[derive(Debug, thiserror::Error)]
#[error("hot-tail handler timed out")]
struct HandlerTimeout;

#[derive(Debug, thiserror::Error)]
#[error("hot-tail handler panicked")]
struct HandlerPanic;

struct Attempt(Cancellation);

impl Drop for Attempt {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

enum AttemptFailure {
    Decode(WireError),
    Handler(PolicyError),
}

type Handler =
    dyn Fn(MessageContext) -> BoxFuture<'static, Result<(), AttemptFailure>> + Send + Sync;

struct Registered {
    invoke: Box<Handler>,
    replay: ReplaySafety,
}

/// Configured application handlers for one hosted, non-durable reader.
/// Immediate/cooldown retries stay in its handler lane. Scheduled work is
/// bounded in memory and never published back to Pulsar.
pub struct TailPolicies {
    endpoint: String,
    origin: TrustedOrigin,
    policies: PolicySet,
    handlers: BTreeMap<(&'static str, u32), Registered>,
    scheduled_capacity: usize,
    timeout: Duration,
}

fn configure(endpoint: &str, mut policies: PolicySet) -> Result<PolicySet, TailPolicyError> {
    raddle::SubscriptionName::try_new(endpoint).map_err(|_| TailPolicyError::Configuration)?;
    if policies.discard_requeues() {
        tracing::warn!(
            endpoint,
            "Pulsar hot-tail cannot requeue: matching requeue actions drop the original"
        );
    }
    Ok(policies)
}

impl TailPolicies {
    /// Sets one bounded schedule budget and per-attempt deadline. Normalized
    /// requeue policies produce a configuration warning before the reader runs.
    pub fn new(
        endpoint: &str,
        origin: TrustedOrigin,
        policies: PolicySet,
        scheduled_capacity: usize,
        timeout: Duration,
    ) -> Result<Self, TailPolicyError> {
        if !(1..=256).contains(&scheduled_capacity)
            || !(Duration::from_millis(1)..=Duration::from_secs(3600)).contains(&timeout)
        {
            return Err(TailPolicyError::Configuration);
        }
        Ok(Self {
            endpoint: endpoint.to_owned(),
            origin,
            policies: configure(endpoint, policies)?,
            handlers: BTreeMap::new(),
            scheduled_capacity,
            timeout,
        })
    }

    /// Registers a handler and its typed application failure. An application
    /// must explicitly authorize repeating effects for retries to run.
    pub fn handle<M, E, F, Fut>(
        &mut self,
        replay: ReplaySafety,
        handler: F,
    ) -> Result<(), TailPolicyError>
    where
        M: WireMessage,
        E: std::error::Error + Send + Sync + 'static,
        F: Fn(M, MessageContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), E>> + Send + 'static,
    {
        raddle::routing::WireMessageType::of::<M>().map_err(|_| TailPolicyError::Configuration)?;
        let key = (M::NAME, M::VERSION);
        if self.handlers.len() >= 1024
            || self.handlers.contains_key(&key)
            || replay == ReplaySafety::AtLeastOnceSend
        {
            return Err(TailPolicyError::Configuration);
        }
        let handler = Arc::new(handler);
        self.handlers.insert(
            key,
            Registered {
                replay,
                invoke: Box::new(move |context| {
                    let handler = Arc::clone(&handler);
                    Box::pin(async move {
                        let message = context
                            .envelope()
                            .decode::<M>()
                            .map_err(AttemptFailure::Decode)?;
                        handler(message, context)
                            .await
                            .map_err(|error| AttemptFailure::Handler(Box::new(error)))
                    })
                }),
            },
        );
        Ok(())
    }

    async fn execute(
        &self,
        work: &mut Work,
        cancellation: &Cancellation,
        paused: &mut Instant,
    ) -> Result<Option<Instant>, TailPolicyError> {
        let registered = self
            .handlers
            .get(&(work.envelope.contract(), work.envelope.version()))
            .ok_or(TailPolicyError::Unhandled)?;
        loop {
            work.attempts = work
                .attempts
                .checked_add(1)
                .ok_or(TailPolicyError::Configuration)?;
            let attempt = Attempt(cancellation.child());
            let context =
                MessageContext::new(self.origin.clone(), work.envelope.clone(), Utc::now())
                    .with_cancellation(attempt.0.clone());
            let invocation =
                AssertUnwindSafe(async { (registered.invoke)(context).await }).catch_unwind();
            let failure: PolicyError = match tokio::time::timeout(self.timeout, invocation).await {
                Ok(Ok(Ok(()))) => return Ok(None),
                Ok(Ok(Err(AttemptFailure::Decode(error)))) => {
                    return Err(TailPolicyError::Decode(error));
                }
                Ok(Ok(Err(AttemptFailure::Handler(error)))) => error,
                Ok(Err(_)) => Box::new(HandlerPanic),
                Err(_) => Box::new(HandlerTimeout),
            };
            drop(attempt);
            let Some(plan) = self.policies.select(
                Direction::Handling,
                &self.endpoint,
                work.envelope.contract(),
                &*failure,
            ) else {
                self.unretained(work, "no matching policy");
                return Ok(None);
            };
            let random = *Uuid::new_v4().as_bytes();
            let sample = u64::from_be_bytes([
                random[0], random[1], random[2], random[3], random[4], random[5], random[9],
                random[10],
            ]);
            let step = plan
                .step(work.attempts, sample)
                .map_err(|_| TailPolicyError::Configuration)?;
            let now = Instant::now();
            let may_retry = matches!(
                registered.replay,
                ReplaySafety::Idempotent | ReplaySafety::Transactional
            );
            if !may_retry
                && matches!(
                    step.action,
                    Action::Immediate | Action::Cooldown(_) | Action::Schedule(_)
                )
            {
                self.unretained(work, "handler replay not authorized");
                return Ok(None);
            }
            if let Some(delay) = step.pause {
                *paused = (*paused).max(deadline(now, delay)?);
            }
            match step.action {
                Action::Immediate => tokio::task::yield_now().await,
                Action::Cooldown(delay) => sleep_until(deadline(now, delay)?).await,
                Action::Schedule(delay) => return Ok(Some(deadline(now, delay)?)),
                Action::Discard => return Ok(None),
                Action::DeadLetter => {
                    self.unretained(work, "no durable fault store");
                    return Ok(None);
                }
                _ => return Err(TailPolicyError::Configuration),
            }
        }
    }

    fn unretained(&self, work: &Work, reason: &'static str) {
        tracing::warn!(endpoint = self.endpoint, message_id = %work.envelope.id(), reason, "hot-tail handler failure was not retained");
    }
}

fn deadline(now: Instant, delay: Duration) -> Result<Instant, TailPolicyError> {
    now.checked_add(delay).ok_or(TailPolicyError::Configuration)
}

struct Work {
    envelope: Envelope,
    attempts: u64,
}

impl Tail {
    /// Runs configured application policy on the same volatile attachment.
    /// Cancellation drops pending in-memory schedules and stops the current
    /// attempt; the separate low-level `listen` remains fail-fast.
    pub async fn listen_with_policy(
        mut self,
        binding: &TailPolicies,
        cancellation: &Cancellation,
    ) -> Result<(), TailPolicyError> {
        let listen = async {
            let mut scheduled = BTreeMap::<(Instant, u64), Work>::new();
            let mut sequence = 0u64;
            let mut paused = Instant::now();
            loop {
                sleep_until(paused).await;
                let due = scheduled.first_key_value().map(|((time, _), _)| *time);
                let ready = async {
                    match due {
                        Some(time) => sleep_until(time).await,
                        None => pending::<()>().await,
                    }
                };
                let mut work = tokio::select! {
                    biased;
                    () = ready => scheduled.pop_first().ok_or(TailPolicyError::Configuration)?.1,
                    input = self.next(), if scheduled.len() < binding.scheduled_capacity => {
                        Work { envelope: input?.decode()?, attempts: 0 }
                    }
                };
                if let Some(at) = binding
                    .execute(&mut work, cancellation, &mut paused)
                    .await?
                {
                    sequence = sequence
                        .checked_add(1)
                        .ok_or(TailPolicyError::Configuration)?;
                    scheduled.insert((at, sequence), work);
                }
            }
        };
        tokio::select! {
            biased;
            () = cancellation.cancelled() => Ok(()),
            result = listen => result,
        }
    }
}

/// Admission into one existing, policy-owned PostgreSQL inbox. Handler effects
/// and stored faults belong to the paired `DurableEndpoint`, not the Reader.
pub struct DurableTailPolicy {
    endpoint: String,
    origin: TrustedOrigin,
    store: Store,
}

impl DurableTailPolicy {
    /// Creates an inbox binding and its matching endpoint in one configuration
    /// step. Register typed `DurableEndpoint::handle_policy` handlers and run
    /// that endpoint through the ordinary Host worker.
    pub fn new(
        store: Store,
        endpoint: &str,
        origin: TrustedOrigin,
        policies: PolicySet,
        parallelism: u32,
    ) -> Result<(Self, DurableEndpoint), TailPolicyError> {
        let mut worker =
            DurableEndpoint::new(store.clone(), endpoint, parallelism, Default::default())
                .map_err(|_| TailPolicyError::Configuration)?;
        worker
            .policies(EndpointPolicies::new(configure(endpoint, policies)?))
            .map_err(|_| TailPolicyError::Configuration)?;
        Ok((
            Self {
                endpoint: endpoint.to_owned(),
                origin,
                store,
            },
            worker,
        ))
    }
}

impl Tail {
    /// Stages live originals in the configured inbox, committing before
    /// reading the next one. Database refusal ends the attachment with an
    /// error; there is no broker ACK, retry, or implied stored fault for
    /// work whose admission failed.
    pub async fn listen_with_durable_policy(
        mut self,
        binding: &DurableTailPolicy,
        cancellation: &Cancellation,
    ) -> Result<(), TailPolicyError> {
        loop {
            let message = tokio::select! {
                biased;
                () = cancellation.cancelled() => return Ok(()),
                result = self.next() => result?,
            };
            let envelope = message.decode()?;
            let mut scope = binding.store.begin().await?;
            scope
                .stage_received(
                    binding.origin.source(),
                    binding.origin.tenant(),
                    &envelope,
                    &[Delivery::new(
                        DeliveryKind::Local,
                        &binding.endpoint,
                        Utc::now(),
                    )],
                )
                .await?;
            scope.commit(Utc::now()).await?;
        }
    }
}
