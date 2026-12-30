use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use chrono::{TimeDelta, Utc};
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Codecs, Envelope, WireMessage};

use crate::logical_deduplication;
use crate::{
    Claim, DeliveryKind, Error, FailureDisposition, LogicalDeduplication, LogicalDeduplicationMode,
    Scope, Store,
};

/// A borrowed transactional handler, boxed at registration only.
pub type HandlerFuture<'scope> =
    Pin<Box<dyn Future<Output = Result<(), FailureDisposition>> + Send + 'scope>>;
type Handler = Box<
    dyn for<'scope> Fn(&'scope Envelope, &'scope mut Scope<'static>) -> HandlerFuture<'scope>
        + Send
        + Sync,
>;

struct Registration {
    handler: Handler,
    logical: Option<LogicalClaim>,
}

struct LogicalClaim {
    window: TimeDelta,
    suffix: Option<String>,
}

impl Registration {
    async fn run(
        &self,
        envelope: &Envelope,
        scope: &mut Scope<'static>,
        mode: LogicalDeduplicationMode,
    ) -> Result<Result<(), FailureDisposition>, Error> {
        if let Some(logical) = &self.logical {
            let Some(id) = envelope
                .headers()
                .get(logical_deduplication::ID_HEADER)
                .filter(|id| !id.trim().is_empty())
            else {
                return Ok(Err(FailureDisposition::Reject));
            };
            let id = match &logical.suffix {
                Some(suffix) => Cow::Owned(format!("{id}{suffix}")),
                None => Cow::Borrowed(id.as_str()),
            };
            let owner = logical.suffix.is_none().then(|| envelope.id());
            if !mode
                .try_claim(scope.connection(), &id, logical.window, owner)
                .await?
            {
                // Consume this inbox delivery without executing business work.
                return Ok(Ok(()));
            }
        }
        Ok((self.handler)(envelope, scope).await)
    }
}

/// Single-writer local dispatcher with bounded execution time.
pub struct Worker {
    store: Store,
    handlers: HashMap<(String, String), Registration>,
    grouping: Option<crate::grouping::Grouping>,
    timeout: Duration,
}
impl Worker {
    /// Uses one active SQLite transaction at a time. The handler budget covers
    /// cooperative Rust futures and SQLite VM work, not writer acquisition,
    /// filesystem I/O, native SQLite functions, or blocking application code.
    pub fn try_new(store: Store, timeout: Duration) -> Result<Self, Error> {
        if timeout.is_zero() || timeout > Duration::from_secs(3600) {
            return Err(Error::Invalid("invalid timeout"));
        }
        Ok(Self {
            store,
            handlers: HashMap::new(),
            grouping: None,
            timeout,
        })
    }
    /// Binds this ordinary worker's subscriptions to one immutable grouping domain.
    /// Use a separate worker for ungrouped subscriptions.
    pub fn with_grouping(mut self, grouping: crate::grouping::Grouping) -> Self {
        self.grouping = Some(grouping);
        self
    }

    /// Registers a typed local handler and explicit upcasters.
    pub fn handle<M, F>(
        &mut self,
        subscription: &str,
        codecs: Codecs,
        handler: F,
    ) -> Result<(), Error>
    where
        M: WireMessage,
        F: for<'scope> Fn(M, &'scope mut Scope<'static>) -> HandlerFuture<'scope>
            + Send
            + Sync
            + 'static,
    {
        self.register(subscription, codecs, None, handler)
    }

    /// Registers an ordinary typed handler with a required `deduplication-id`
    /// envelope header. Enable logical storage first with
    /// [`Store::enable_logical_deduplication`]. Blank or missing keys reject.
    ///
    /// Passing a `Duration` keeps the single-chain contract: the exact key is
    /// shared across the file in the selected comparison mode. Use
    /// [`LogicalDeduplication::for_chain`] for separately registered handlers.
    /// Neither option adds tenant identity. As in Wolverine, a scoped ID is
    /// derived by suffixing the key; changing the registration's scope or
    /// stable name does not move claims made under its old configuration.
    ///
    /// The claim commits with this SQLite execution; failure rolls it back.
    /// After [`Store::enable_logical_claim_recovery`], a file-wide registration
    /// can finish its own envelope's reservation. Rollback restores ownership.
    /// Chain-scoped registrations still claim only their suffixed keys.
    /// A duplicate completes its inbox job without invoking the handler.
    /// An expired claim still refuses repeats until explicitly reaped.
    pub fn handle_deduplicated<M, F>(
        &mut self,
        subscription: &str,
        codecs: Codecs,
        logical: impl Into<LogicalDeduplication>,
        handler: F,
    ) -> Result<(), Error>
    where
        M: WireMessage,
        F: for<'scope> Fn(M, &'scope mut Scope<'static>) -> HandlerFuture<'scope>
            + Send
            + Sync
            + 'static,
    {
        let logical = logical.into();
        let window = TimeDelta::from_std(logical.window)
            .ok()
            .filter(|window| *window > TimeDelta::zero())
            .ok_or(Error::Invalid("invalid logical deduplication window"))?;
        let suffix = logical
            .chain_scoped
            .then(|| logical_deduplication::chain_suffix(subscription, M::NAME));
        self.register(
            subscription,
            codecs,
            Some(LogicalClaim { window, suffix }),
            handler,
        )
    }

    fn register<M, F>(
        &mut self,
        subscription: &str,
        codecs: Codecs,
        logical: Option<LogicalClaim>,
        handler: F,
    ) -> Result<(), Error>
    where
        M: WireMessage,
        F: for<'scope> Fn(M, &'scope mut Scope<'static>) -> HandlerFuture<'scope>
            + Send
            + Sync
            + 'static,
    {
        raddle::SubscriptionName::try_new(subscription)
            .map_err(|_| Error::Invalid("invalid subscription"))?;
        let key = (subscription.to_owned(), M::NAME.to_owned());
        if self.handlers.contains_key(&key) {
            return Err(Error::Invalid("duplicate handler"));
        }
        self.handlers.insert(
            key,
            Registration {
                handler: Box::new(move |envelope, scope| match codecs.decode::<M>(envelope) {
                    Ok(message) => handler(message, scope),
                    Err(_) => Box::pin(async { Err(FailureDisposition::Reject) }),
                }),
                logical,
            },
        );
        Ok(())
    }
    /// Observes at most one claim from registered destination queues only.
    /// Other destinations, including their expiry sweep, remain untouched. Workers
    /// sharing one destination must register its complete contract set. Ownership
    /// loss stays local; other errors propagate. `true` does not imply success.
    ///
    /// The deadline interrupts SQLite VM work.
    /// Dropping the future interrupts in-flight SQL and closes its connection,
    /// rolling back writes; the claim remains recoverable after lease expiry.
    pub async fn run_once(&self) -> Result<bool, Error> {
        let destinations = self
            .handlers
            .keys()
            .map(|(destination, _)| destination.as_str())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        let Some(claim) = self
            .store
            .claim_registered(
                &destinations,
                self.grouping.as_ref(),
                self.timeout + Duration::from_secs(5),
                Utc::now(),
            )
            .await?
            .pop()
        else {
            return Ok(false);
        };
        observed(self.process(claim).await)
    }

    async fn process(&self, claim: Claim) -> Result<(), Error> {
        let envelope = match claim.envelope() {
            Ok(value) => value,
            Err(_) => {
                self.store
                    .fail(&claim, FailureDisposition::Reject, Utc::now())
                    .await?;
                return Ok(());
            }
        };
        let Some(handler) = self.handlers.get(&(
            claim.destination().to_owned(),
            envelope.contract().to_owned(),
        )) else {
            self.store
                .fail(&claim, FailureDisposition::Reject, Utc::now())
                .await?;
            return Ok(());
        };
        let mut scope = self
            .store
            .worker_execution(&claim, Utc::now(), self.timeout)
            .await?;
        let result = tokio::time::timeout(
            self.timeout,
            handler.run(
                &envelope,
                &mut scope,
                self.store.logical_deduplication_mode(),
            ),
        )
        .await;
        let expired = scope.stop_deadline().await?;
        let outcome = match result {
            _ if expired => Err(FailureDisposition::Retry),
            Err(_) => Err(FailureDisposition::Retry),
            Ok(Ok(outcome)) => outcome,
            Ok(Err(error)) => {
                scope.rollback().await?;
                return Err(error);
            }
        };
        match outcome {
            Ok(()) => match scope.commit(Utc::now()).await {
                Ok(()) => {}
                // RollbackOnly is returned only after a successful rollback.
                // The failed input is retryable; unknown database outcomes are
                // not evidence of rollback and must still reach the caller.
                Err(Error::RollbackOnly) => {
                    self.store
                        .fail(&claim, FailureDisposition::Retry, Utc::now())
                        .await?;
                }
                Err(error) => return Err(error),
            },
            Err(disposition) => {
                scope.rollback().await?;
                self.store.fail(&claim, disposition, Utc::now()).await?;
            }
        }
        Ok(())
    }
}

/// One-at-a-time confirmed publication avoids claiming work that can expire in a local queue.
pub struct OutboxWorker<T> {
    pub(crate) store: Store,
    transport: T,
    pub(crate) timeout: Duration,
}
impl<T: Transport> OutboxWorker<T> {
    /// Sets a positive bounded publication timeout.
    pub fn try_new(store: Store, transport: T, timeout: Duration) -> Result<Self, Error> {
        if timeout.is_zero() || timeout > Duration::from_secs(3600) {
            return Err(Error::Invalid("invalid timeout"));
        }
        Ok(Self {
            store,
            transport,
            timeout,
        })
    }

    /// Returns the owned transport for explicit shutdown after batch futures finish.
    /// This worker starts no background tasks; consuming it cannot race a borrowed batch.
    pub fn into_transport(self) -> T {
        self.transport
    }

    /// Publishes at most one due message and preserves its identity across retries.
    /// `true` reports an observed claim, including ownership loss. A successor's
    /// custody remains untouched; genuine database and configuration errors propagate.
    pub async fn run_once(&self) -> Result<bool, Error> {
        let Some(claim) = self
            .store
            .claim(
                DeliveryKind::Remote,
                1,
                self.timeout + Duration::from_secs(5),
                Utc::now(),
            )
            .await?
            .pop()
        else {
            return Ok(false);
        };
        self.process_outbox(claim).await
    }

    pub(crate) async fn process_outbox(&self, claim: Claim) -> Result<bool, Error> {
        observed(self.process(claim).await)
    }

    async fn process(&self, claim: Claim) -> Result<(), Error> {
        let envelope = match claim.envelope() {
            Ok(value) => value,
            Err(_) => {
                self.store
                    .fail(&claim, FailureDisposition::Reject, Utc::now())
                    .await?;
                return Ok(());
            }
        };
        match tokio::time::timeout(
            self.timeout,
            self.transport
                .publish_scoped(claim.destination(), Some(claim.tenant()), &envelope),
        )
        .await
        {
            Ok(Ok(())) => self.store.complete(&claim, Utc::now()).await?,
            result => {
                self.store
                    .fail(
                        &claim,
                        if matches!(result, Ok(Err(TransportError::Rejected))) {
                            FailureDisposition::Reject
                        } else {
                            FailureDisposition::Retry
                        },
                        Utc::now(),
                    )
                    .await?
            }
        }
        Ok(())
    }
}

fn observed(result: Result<(), Error>) -> Result<bool, Error> {
    match result {
        Ok(()) | Err(Error::StaleClaim) => Ok(true),
        Err(error) => Err(error),
    }
}
