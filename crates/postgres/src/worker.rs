use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Codecs, Envelope, WireMessage};
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use crate::cluster::{Cluster, ClusterError, Lease, SHARD_TRANSACTION_START};
use crate::tracking::FaultObserver;
use crate::{
    Claim, Delivery, DeliveryKind, Error, FailureDisposition, FaultFailure, HandlerFault,
    LogicalDeduplicationMode, LogicalDeduplicationScope, RetryPolicy, Scope, Store, TrackedFaults,
    fault, logical_deduplication,
};

mod durability_pass;
mod exclusive_inbox;
mod inbox_recovery;
mod outbox_recovery;
mod sending;
pub use durability_pass::{
    DurabilityExtension, DurabilityPass, DurabilityPassOptions, DurabilityPassReport,
    DurabilityProgress, DurabilityStage, DurabilityStageOutcome, DurabilityStepFuture,
    DurabilityStore, DurabilityStoresReport, PassRetention, run_durability_stores,
};
pub use exclusive_inbox::{
    CoordinatedExclusiveInbox, CoordinatedExclusiveRecoveryState,
    CoordinatedExclusiveRecoveryStore, ExclusiveInbox, ExclusiveRecoveryOutcome,
    ExclusiveRecoveryStore, recover_coordinated_exclusive_stores, recover_exclusive_stores,
};
pub use inbox_recovery::{InboxRecoveryCount, InboxRecoveryPlan};
pub use outbox_recovery::OutboxRecoveryReport;
pub use sending::SendingPolicies;

#[derive(Clone, Copy)]
pub(crate) enum Assignment<'a> {
    Namespace(&'a Cluster, &'a Lease),
    Shard(&'a Cluster, &'a Lease),
}

impl Assignment<'_> {
    fn begin_statement(self) -> Option<Cow<'static, str>> {
        match self {
            Self::Namespace(..) => None,
            Self::Shard(..) => Some(Cow::Borrowed(SHARD_TRANSACTION_START)),
        }
    }

    async fn fence(self, tx: &mut Transaction<'_, Postgres>) -> Result<(), ClusterError> {
        match self {
            Self::Namespace(cluster, lease) => cluster.fence(tx, lease, false).await,
            Self::Shard(cluster, lease) => cluster.fence_shard(tx, lease).await,
        }
    }
}

/// Handler retry disposition. Domain error messages are not persisted.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum HandlerFailure {
    /// Retry with bounded backoff.
    Retry,
    /// Quarantine immediately.
    Reject,
}

/// A borrowed transaction handler future, boxed only at the registry boundary.
pub type HandlerFuture<'scope> =
    Pin<Box<dyn Future<Output = Result<(), HandlerFailure>> + Send + 'scope>>;

/// A borrowed transaction handler future with a typed terminal-fault disposition.
pub type FaultHandlerFuture<'scope, E> =
    Pin<Box<dyn Future<Output = Result<(), FaultFailure<E>>> + Send + 'scope>>;

type FaultBody = Box<dyn FnOnce() -> Result<serde_json::Value, serde_json::Error> + Send>;

enum AttemptFailure {
    Ordinary(HandlerFailure),
    Typed {
        disposition: FailureDisposition,
        destination: Arc<str>,
        error_type: &'static str,
        message: FaultBody,
    },
}

impl AttemptFailure {
    fn disposition(&self) -> FailureDisposition {
        match self {
            Self::Ordinary(HandlerFailure::Reject) => FailureDisposition::Reject,
            Self::Ordinary(HandlerFailure::Retry) => FailureDisposition::Retry,
            Self::Typed { disposition, .. } => *disposition,
        }
    }
}

type AttemptFuture<'scope> =
    Pin<Box<dyn Future<Output = Result<(), AttemptFailure>> + Send + 'scope>>;
type Handler = Box<
    dyn for<'scope> Fn(&'scope Envelope, &'scope mut Scope<'static>) -> AttemptFuture<'scope>
        + Send
        + Sync,
>;

struct Registration {
    handler: Handler,
    logical_claim: Option<LogicalClaim>,
}

struct LogicalClaim {
    window: TimeDelta,
    chain: String,
}

impl Registration {
    async fn run(
        &self,
        envelope: &Envelope,
        scope: &mut Scope<'static>,
        mode: LogicalDeduplicationMode,
    ) -> Result<Result<(), AttemptFailure>, Error> {
        if let Some(claim) = &self.logical_claim {
            let Some(id) = envelope
                .headers()
                .get("deduplication-id")
                .filter(|id| !id.trim().is_empty() && !id.contains('\0'))
            else {
                return Ok(Err(AttemptFailure::Ordinary(HandlerFailure::Reject)));
            };
            if mode == LogicalDeduplicationMode::CompareByString && id.chars().count() > 250 {
                return Ok(Err(AttemptFailure::Ordinary(HandlerFailure::Reject)));
            }
            match logical_deduplication::try_claim(
                scope,
                mode,
                &claim.chain,
                id,
                claim.window,
                envelope.id(),
            )
            .await
            {
                Ok(true) => {}
                Ok(false) => return Ok(Ok(())),
                Err(Error::Database(sqlx::Error::Database(error)))
                    if error.code().as_deref() == Some("57014") =>
                {
                    // The server's statement deadline can win the race with Tokio's.
                    return Ok(Err(AttemptFailure::Ordinary(HandlerFailure::Retry)));
                }
                Err(error) => return Err(error),
            }
        }
        Ok((self.handler)(envelope, scope).await)
    }
}

/// Registered transactional local handlers. No network effects belong in handlers.
pub struct Worker {
    store: Store,
    handlers: HashMap<(String, String), Registration>,
    policy: RetryPolicy,
}

impl Worker {
    /// Builds a worker using the application's store and bounded execution policy.
    pub fn new(store: Store, policy: RetryPolicy) -> Self {
        Self {
            store,
            handlers: HashMap::new(),
            policy,
        }
    }

    /// Registers a typed handler and its pure schema migrations.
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

    /// Registers an ordinary local handler with opt-in terminal fault delivery.
    ///
    /// After the handler rolls back and the fenced dead-letter transition
    /// commits, a separate best-effort transaction stages a [`HandlerFault`]
    /// for the configured remote alias. Authorize that alias to receive the
    /// decoded application message. A fault-staging failure does not replay the
    /// terminal handler. Nonterminal retries, decoding errors, timeouts and
    /// grouped or dedicated inbox execution do not produce a fault.
    pub fn handle_with_faults<M, E, F>(
        &mut self,
        subscription: &str,
        codecs: Codecs,
        fault_destination: &str,
        handler: F,
    ) -> Result<(), Error>
    where
        M: WireMessage,
        E: std::error::Error + Send + 'static,
        F: for<'scope> Fn(&'scope M, &'scope mut Scope<'static>) -> FaultHandlerFuture<'scope, E>
            + Send
            + Sync
            + 'static,
    {
        if matches!(M::NAME, HandlerFault::NAME | "raddle.fault") {
            return Err(Error::Invalid("recursive fault notification"));
        }
        raddle::SubscriptionName::try_new(fault_destination)
            .map_err(|_| Error::Invalid("invalid fault destination"))?;
        let destination: Arc<str> = fault_destination.into();
        let handler = Arc::new(handler);
        self.register_attempt::<M>(subscription, codecs, None, move |message, scope| {
            let handler = Arc::clone(&handler);
            let destination = Arc::clone(&destination);
            Box::pin(async move {
                match handler(&message, scope).await {
                    Ok(()) => Ok(()),
                    Err(failure) => {
                        let (disposition, _error) = failure.parts();
                        Err(AttemptFailure::Typed {
                            disposition,
                            destination,
                            error_type: std::any::type_name::<E>(),
                            message: Box::new(move || serde_json::to_value(message)),
                        })
                    }
                }
            })
        })
    }

    /// Registers an ordinary typed handler requiring a `deduplication-id`
    /// envelope header. Missing, blank, or NUL-containing IDs are rejected.
    /// String mode also rejects IDs longer than 250 characters.
    /// First provision the store's selected mode with
    /// [`Store::enable_logical_deduplication`].
    ///
    /// This uses a single namespace across tenants and destinations in the
    /// store schema. Hash mode keys on the SHA-256 of the exact UTF-8 ID;
    /// string mode compares IDs using PostgreSQL's column collation.
    /// A retained claim completes the inbox job without invoking the handler.
    /// The claim, scoped writes and inbox completion share one transaction.
    /// A migrated table lets this worker finish an independent reservation made
    /// by the exact envelope. A rollback restores that reservation rather than
    /// consuming it. Expiry alone does not remove a claim.
    pub fn handle_deduplicated<M, F>(
        &mut self,
        subscription: &str,
        codecs: Codecs,
        window: Duration,
        handler: F,
    ) -> Result<(), Error>
    where
        M: WireMessage,
        F: for<'scope> Fn(M, &'scope mut Scope<'static>) -> HandlerFuture<'scope>
            + Send
            + Sync
            + 'static,
    {
        self.handle_deduplicated_in_scope(
            subscription,
            codecs,
            window,
            LogicalDeduplicationScope::Store,
            handler,
        )
    }

    /// Registers a deduplicated handler with an explicit claim namespace.
    ///
    /// Use [`LogicalDeduplicationScope::HandlerChain`] for independently
    /// registered chains that must each process the same ID. A chain's stable
    /// identity is its `(subscription, contract)`, not the worker or tenant.
    /// Changing an existing registration's scope does not move its claims.
    /// Provision the store as for [`Worker::handle_deduplicated`].
    pub fn handle_deduplicated_in_scope<M, F>(
        &mut self,
        subscription: &str,
        codecs: Codecs,
        window: Duration,
        scope: LogicalDeduplicationScope,
        handler: F,
    ) -> Result<(), Error>
    where
        M: WireMessage,
        F: for<'scope> Fn(M, &'scope mut Scope<'static>) -> HandlerFuture<'scope>
            + Send
            + Sync
            + 'static,
    {
        let window = TimeDelta::from_std(window)
            .ok()
            .filter(|window| *window > TimeDelta::zero())
            .ok_or(Error::Invalid("invalid logical deduplication window"))?;
        let chain = match scope {
            LogicalDeduplicationScope::Store => String::new(),
            LogicalDeduplicationScope::HandlerChain => format!("{subscription}/{}", M::NAME),
        };
        self.register(
            subscription,
            codecs,
            Some(LogicalClaim { window, chain }),
            handler,
        )
    }

    fn register<M, F>(
        &mut self,
        subscription: &str,
        codecs: Codecs,
        logical_claim: Option<LogicalClaim>,
        handler: F,
    ) -> Result<(), Error>
    where
        M: WireMessage,
        F: for<'scope> Fn(M, &'scope mut Scope<'static>) -> HandlerFuture<'scope>
            + Send
            + Sync
            + 'static,
    {
        self.register_attempt::<M>(
            subscription,
            codecs,
            logical_claim,
            move |message, scope| {
                let attempt = handler(message, scope);
                Box::pin(async move { attempt.await.map_err(AttemptFailure::Ordinary) })
            },
        )
    }

    fn register_attempt<M: WireMessage>(
        &mut self,
        subscription: &str,
        codecs: Codecs,
        logical_claim: Option<LogicalClaim>,
        handler: impl for<'scope> Fn(M, &'scope mut Scope<'static>) -> AttemptFuture<'scope>
        + Send
        + Sync
        + 'static,
    ) -> Result<(), Error> {
        raddle::SubscriptionName::try_new(subscription)
            .map_err(|_| Error::Invalid("invalid subscription"))?;
        let key = (subscription.to_owned(), M::NAME.to_owned());
        if self.handlers.contains_key(&key) {
            return Err(Error::Invalid("duplicate transactional handler"));
        }
        self.handlers.insert(
            key,
            Registration {
                handler: Box::new(move |envelope, scope| {
                    let message = if scope.is_grouped_execution() {
                        // Grouped envelopes were canonicalized before admission.
                        // New codec rules must not reinterpret a retained delivery.
                        envelope.decode::<M>()
                    } else {
                        codecs.decode::<M>(envelope)
                    };
                    match message {
                        Ok(message) => handler(message, scope),
                        Err(_) => Box::pin(async {
                            Err(AttemptFailure::Ordinary(HandlerFailure::Reject))
                        }),
                    }
                }),
                logical_claim,
            },
        );
        Ok(())
    }

    /// Processes one bounded batch from registered destination queues only.
    /// Other queues, including their expiry sweep, remain untouched. Workers
    /// sharing a destination must register its complete contract set.
    /// Returns the number of observed claims, not successful executions. Lost
    /// claims belong to recovery, not this poller; other errors propagate after
    /// the current batch joins and leave remaining leases recoverable.
    pub async fn run_once(&self, limit: u32) -> Result<usize, Error> {
        self.run_registered(&self.destinations(), limit, Utc::now())
            .await
    }

    fn destinations(&self) -> Vec<&str> {
        self.handlers
            .keys()
            .map(|(destination, _)| destination.as_str())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    async fn run_registered(
        &self,
        destinations: &[&str],
        limit: u32,
        now: DateTime<Utc>,
    ) -> Result<usize, Error> {
        let claims = self
            .store
            .claim_registered(
                destinations,
                limit,
                self.policy.timeout() + Duration::from_secs(5),
                now,
            )
            .await?;
        self.execute_claims(claims, limit).await
    }

    /// Poll one enrolled direct subscription through the same transaction and
    /// retry path as ordinary claims. The slot is acquired before the attempt.
    pub async fn run_grouped_once(
        &self,
        destination: &str,
        grouping: &crate::grouping::Grouping,
        limit: u32,
    ) -> Result<usize, Error> {
        if grouping.mode() != crate::grouping::Mode::Direct
            || !self.handlers.keys().any(|(name, _)| name == destination)
        {
            return Err(Error::Invalid(
                "grouped worker requires an enrolled direct handler",
            ));
        }
        let claims = self
            .store
            .claim_grouped_for(
                destination,
                grouping,
                limit,
                self.policy.timeout() + Duration::from_secs(5),
            )
            .await?;
        self.execute_claims(claims, limit).await
    }

    async fn execute_claims(&self, claims: Vec<crate::Claim>, limit: u32) -> Result<usize, Error> {
        use futures_util::stream::StreamExt;

        let count = claims.len();
        let results = futures_util::stream::iter(claims)
            .map(|claim| self.process(claim, None, None))
            .buffer_unordered(limit as usize)
            .collect::<Vec<_>>()
            .await;
        finish_batch(count, results)
    }

    async fn process(
        &self,
        claim: Claim,
        transaction: Option<Transaction<'static, Postgres>>,
        assignment: Option<Assignment<'_>>,
    ) -> Result<(), Error> {
        let envelope = match claim.envelope() {
            Ok(envelope) => envelope,
            Err(_) => {
                return self
                    .reject(&claim, transaction, "invalid-envelope", assignment)
                    .await;
            }
        };
        let Some(handler) = self.handlers.get(&(
            claim.destination().to_owned(),
            envelope.contract().to_owned(),
        )) else {
            return self
                .reject(&claim, transaction, "unregistered-contract", assignment)
                .await;
        };
        let ordinary =
            transaction.is_none() && assignment.is_none() && claim.grouping_mode.is_none();
        let mut scope = match transaction {
            Some(mut transaction) => {
                let now = sqlx::query_scalar("SELECT clock_timestamp()")
                    .fetch_one(&mut *transaction)
                    .await?;
                self.store.execution_in(transaction, &claim, now).await?
            }
            None => self.store.execution(&claim, Utc::now()).await?,
        };
        sqlx::query("SELECT set_config('statement_timeout', $1, true)")
            .bind(self.policy.timeout().as_millis().to_string())
            .execute(scope.connection())
            .await?;
        match tokio::time::timeout(
            self.policy.timeout(),
            handler.run(&envelope, &mut scope, self.store.logical_deduplication_mode),
        )
        .await
        {
            Ok(Ok(Ok(()))) => match scope.commit(Utc::now()).await {
                // Rollback is confirmed; recheck any exclusive assignment
                // before settling this claim outside the handler transaction.
                Err(Error::RollbackOnly) => {
                    self.fail_claim(
                        &claim,
                        FailureDisposition::Retry,
                        "rollback-only",
                        assignment,
                    )
                    .await
                }
                result => result,
            },
            Ok(Err(error)) => {
                scope.rollback().await?;
                Err(error)
            }
            outcome => {
                scope.rollback().await?;
                let failure = match outcome {
                    Ok(Ok(Err(failure))) => failure,
                    _ => AttemptFailure::Ordinary(HandlerFailure::Retry),
                };
                let disposition = failure.disposition();
                let code = match disposition {
                    FailureDisposition::Reject => "rejected",
                    FailureDisposition::Retry => "retry",
                };
                if ordinary
                    && claim.terminal(disposition)
                    && let AttemptFailure::Typed {
                        destination,
                        error_type,
                        message,
                        ..
                    } = failure
                {
                    let settled_at = self
                        .store
                        .settle_faulting_claim(&claim, disposition, self.policy, code)
                        .await?;
                    let enqueue = fault::enqueue(
                        &self.store,
                        &destination,
                        &claim,
                        &envelope,
                        error_type,
                        message,
                        settled_at,
                    );
                    if !matches!(
                        tokio::time::timeout(self.policy.timeout(), enqueue).await,
                        Ok(Ok(()))
                    ) {
                        tracing::error!(job_id = %claim.id(), "terminal handler fault was not confirmed in the outbox");
                    }
                } else {
                    self.fail_claim(&claim, disposition, code, assignment)
                        .await?;
                }
                Ok(())
            }
        }
    }

    async fn reject(
        &self,
        claim: &Claim,
        transaction: Option<Transaction<'static, Postgres>>,
        code: &'static str,
        assignment: Option<Assignment<'_>>,
    ) -> Result<(), Error> {
        if let Some(transaction) = transaction {
            transaction.rollback().await?;
        }
        self.fail_claim(claim, FailureDisposition::Reject, code, assignment)
            .await
    }

    async fn fail_claim(
        &self,
        claim: &Claim,
        disposition: FailureDisposition,
        code: &'static str,
        assignment: Option<Assignment<'_>>,
    ) -> Result<(), Error> {
        if let Some(assignment) = assignment {
            // Rolling back the handler also released its fence. If departure
            // or takeover won in between, leave the claim for normal recovery.
            let mut tx = Transaction::begin(
                self.store.pool.acquire().await?,
                assignment.begin_statement(),
            )
            .await?;
            assignment.fence(&mut tx).await?;
            let now = sqlx::query_scalar("SELECT clock_timestamp()")
                .fetch_one(&mut *tx)
                .await?;
            Store::fail_on(&mut *tx, claim, disposition, self.policy, code, now).await?;
            tx.commit().await?;
            #[cfg(feature = "store-metrics")]
            self.store.record_failure_settlement(claim, disposition);
            return Ok(());
        }
        self.store
            .fail(claim, disposition, self.policy, code, Utc::now())
            .await
    }

    /// Polls until shutdown is requested; in-flight batches are joined before return.
    pub async fn run(
        &self,
        limit: u32,
        interval: Duration,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> Result<(), Error> {
        if interval.is_zero() {
            return Err(Error::Invalid("zero polling interval"));
        }
        loop {
            if *shutdown.borrow() {
                return Ok(());
            }
            self.run_once(limit).await?;
            tokio::select! {
                _ = tokio::time::sleep(interval) => {},
                changed = shutdown.changed() => if changed.is_err() || *shutdown.borrow() { return Ok(()); }
            }
        }
    }
}

/// Confirmed outbox publishing with stable identities and fenced completion.
pub struct OutboxWorker<T> {
    store: Store,
    transport: T,
    policy: RetryPolicy,
    sending: Option<SendingPolicies>,
    fault_observer: Option<FaultObserver>,
}

impl<T: Transport> OutboxWorker<T> {
    /// Uses a transport that acknowledges broker acceptance explicitly.
    pub fn new(store: Store, transport: T, policy: RetryPolicy) -> Self {
        Self {
            store,
            transport,
            policy,
            sending: None,
            fault_observer: None,
        }
    }

    /// Installs bounded sender recovery for explicitly configured remote aliases.
    /// Ordinary same-store transfers and unconfigured aliases retain their existing path.
    pub fn with_sending_policies(mut self, sending: SendingPolicies) -> Self {
        self.sending = Some(sending);
        self
    }

    /// Observes future confirmed fault sends for one tenant and original
    /// envelope on the ordinary external transport path.
    ///
    /// Arm the observer before polling. A matching send is reported after
    /// transport confirmation, before fenced completion of the outbox row.
    /// Replacing the observer closes the previous receiver.
    pub fn track_auto_faults(&mut self, tenant: &str, original: &Envelope) -> TrackedFaults {
        let (observer, tracked) = FaultObserver::attach(tenant, original);
        self.fault_observer = Some(observer);
        tracked
    }

    /// Returns the owned transport for explicit shutdown after batch futures finish.
    /// This worker starts no background tasks; consuming it cannot race a borrowed batch.
    pub fn into_transport(self) -> T {
        self.transport
    }

    /// Drains a bounded outbox batch. Same-store queue transfers commit inside
    /// PostgreSQL; external publications run outside database transactions.
    /// Returns observed claims, not confirmed completions. Lost claims are left
    /// to their current owner; other errors propagate after the batch joins.
    pub async fn run_once(&self, limit: u32) -> Result<usize, Error> {
        self.run_once_inner(None, limit, None).await
    }

    /// Flushes one configured destination without claiming unrelated endpoints.
    /// Counts observed claims and handles ownership loss as in `run_once`.
    pub async fn run_once_for(&self, destination: &str, limit: u32) -> Result<usize, Error> {
        self.run_once_inner(Some(destination), limit, None).await
    }

    /// Publishes a hosted batch until cooperative shutdown. Unconfirmed sends
    /// return to pending custody with their original retry state if the lease
    /// is still owned. A peer may already have accepted such a send; replay
    /// retains identity and can deliver a duplicate.
    pub async fn run_once_until_shutdown(
        &self,
        limit: u32,
        shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> Result<usize, Error> {
        if *shutdown.borrow() || shutdown.has_changed().is_err() {
            return Ok(0);
        }
        self.run_once_inner(None, limit, Some(shutdown)).await
    }

    /// Publishes only the eligible remote jobs listed for a tenant and
    /// destination. Other jobs, including their expiry state, are untouched.
    /// Accepts up to 256 job IDs and preserves ordinary partition ordering.
    pub async fn run_once_for_receipt(
        &self,
        tenant: &str,
        destination: &str,
        jobs: &[Uuid],
    ) -> Result<usize, Error> {
        let claims = self
            .store
            .claim_remote_receipt(
                tenant,
                destination,
                jobs,
                self.policy.timeout() + Duration::from_secs(5),
                Utc::now(),
            )
            .await?;
        self.publish_claims(claims, None, false).await
    }

    /// Dispatches only the matching ordinary remote envelope, preserving the
    /// current retry due time. Observe the committed claim before transport I/O.
    /// `None` means no eligible match. Only `Completed` means confirmed AND
    /// marked. A transport can have confirmed even when settlement fails.
    /// Expiring jobs require scoped, confirmed native expiration. Unsupported
    /// transports are refused before claiming. Expiry gates send start; after
    /// a send the execution lease governs settlement.
    pub async fn publish_exact_remote(
        &self,
        source: &str,
        tenant: &str,
        envelope: &Envelope,
        delivery: &Delivery,
        claimed: impl FnOnce(Uuid),
    ) -> Result<Option<crate::JobStatus>, Error> {
        if self.sending.is_some() {
            return Err(Error::Invalid(
                "exact remote requires ordinary outbox policy",
            ));
        }
        if delivery.expires_at.is_some() && !self.transport.supports_confirmed_expiration() {
            return Err(Error::Invalid("confirmed expiration unsupported"));
        }
        let lease = self.policy.timeout() + Duration::from_secs(5);
        let Some(claim) = self
            .store
            .claim_exact_remote(source, tenant, envelope, delivery, lease)
            .await?
        else {
            return Ok(None);
        };
        claimed(claim.id());
        // The claim observer and pool checkout can consume the start budget.
        let live = sqlx::query(
            "SELECT id FROM raddle_jobs WHERE id=$1 AND owner=$2
            AND generation=$3 AND status='active' AND lease_until>clock_timestamp()
            AND expires_at IS NOT DISTINCT FROM $4
            AND (expires_at IS NULL OR expires_at>clock_timestamp())",
        )
        .bind(claim.id)
        .bind(claim.owner)
        .bind(claim.generation)
        .bind(delivery.expires_at)
        .fetch_optional(&self.store.pool)
        .await?;
        if live.is_none() {
            return Err(Error::StaleClaim);
        }
        self.publish_ordinary(claim, None, true, delivery.expires_at)
            .await
            .map(Some)
    }

    async fn run_once_inner(
        &self,
        destination: Option<&str>,
        limit: u32,
        shutdown: Option<tokio::sync::watch::Receiver<bool>>,
    ) -> Result<usize, Error> {
        let lease = self.policy.timeout() + Duration::from_secs(5);
        let claims = self
            .store
            .claim_outbox(destination, limit, lease, Utc::now())
            .await?;
        self.publish_claims(claims, shutdown, false).await
    }

    async fn publish_claims(
        &self,
        claims: Vec<Claim>,
        shutdown: Option<tokio::sync::watch::Receiver<bool>>,
        database_clock: bool,
    ) -> Result<usize, Error> {
        use futures_util::stream::StreamExt;

        let count = claims.len();
        if count == 0 {
            return Ok(0);
        }
        let results = futures_util::stream::iter(claims)
            .map(|claim| self.publish_claim(claim, shutdown.clone(), database_clock))
            .buffer_unordered(count)
            .collect::<Vec<_>>()
            .await;
        finish_batch(count, results)
    }

    async fn publish_claim(
        &self,
        claim: Claim,
        shutdown: Option<tokio::sync::watch::Receiver<bool>>,
        database_clock: bool,
    ) -> Result<(), Error> {
        if !claim.same_store_queue
            && let Some(sending) = &self.sending
            && let Some(endpoint) = sending.endpoint(claim.destination())
        {
            return self
                .publish_with_policy(sending, endpoint, &claim, shutdown, database_clock)
                .await;
        }
        self.publish_ordinary(claim, shutdown, database_clock, None)
            .await
            .map(|_| ())
    }

    async fn publish_ordinary(
        &self,
        claim: Claim,
        mut shutdown: Option<tokio::sync::watch::Receiver<bool>>,
        database_clock: bool,
        expires_at: Option<DateTime<Utc>>,
    ) -> Result<crate::JobStatus, Error> {
        use crate::JobStatus;
        enum Completion {
            Published,
            Transferred,
            StaleClaim,
        }

        let publish = async {
            let Ok(envelope) = claim.envelope() else {
                return Err((FailureDisposition::Reject, "invalid-envelope"));
            };
            if claim.same_store_queue {
                return match tokio::time::timeout(
                    self.policy.timeout(),
                    self.transfer_to_same_store(&claim, &envelope, database_clock),
                )
                .await
                {
                    Ok(Ok(())) => Ok(Completion::Transferred),
                    Ok(Err(Error::StaleClaim)) => Ok(Completion::StaleClaim),
                    Ok(Err(Error::IdentityConflict)) => {
                        Err((FailureDisposition::Reject, "queue-identity-conflict"))
                    }
                    _ => Err((FailureDisposition::Retry, "queue-transfer-failed")),
                };
            }
            match tokio::time::timeout(
                self.policy.timeout(),
                self.publish_with_deadline(&claim, &envelope, expires_at),
            )
            .await
            {
                Ok(Ok(())) => Ok(Completion::Published),
                Ok(Err(
                    TransportError::Rejected
                    | TransportError::Unroutable
                    | TransportError::Oversized,
                )) => Err((FailureDisposition::Reject, "publish-failed")),
                _ => Err((FailureDisposition::Retry, "publish-failed")),
            }
        };
        let outcome = if let Some(shutdown) = &mut shutdown {
            let outcome = tokio::select! {
                biased;
                _ = shutdown.wait_for(|stopping| *stopping) => None,
                outcome = publish => Some(outcome),
            };
            // A failure returned while stop raced the operation does not turn
            // interrupted work into a failed retry.
            outcome.filter(|outcome| {
                outcome.is_ok() || (!*shutdown.borrow() && shutdown.has_changed().is_ok())
            })
        } else {
            Some(publish.await)
        };
        let Some(outcome) = outcome else {
            self.store.release_interrupted_send(&claim).await?;
            return Ok(JobStatus::Ready);
        };
        let failure = match outcome {
            Ok(Completion::Published) => None,
            Ok(Completion::Transferred) => return Ok(JobStatus::Completed),
            Ok(Completion::StaleClaim) => return Err(Error::StaleClaim),
            Err(failure) => Some(failure),
        };
        self.store
            .settle_publication(&claim, failure, self.policy, database_clock)
            .await
    }

    async fn publish_confirmed(
        &self,
        claim: &Claim,
        envelope: &Envelope,
    ) -> Result<(), TransportError> {
        self.publish_with_deadline(claim, envelope, None).await
    }

    async fn publish_with_deadline(
        &self,
        claim: &Claim,
        envelope: &Envelope,
        expires_at: Option<DateTime<Utc>>,
    ) -> Result<(), TransportError> {
        if let Some(deadline) = expires_at {
            if deadline <= Utc::now() {
                return Err(TransportError::Rejected);
            }
            self.transport
                .preflight_publish(claim.destination(), Some(claim.tenant()))?;
            self.transport
                .publish_scoped_expiring_confirmed(
                    claim.destination(),
                    claim.tenant(),
                    envelope,
                    deadline.into(),
                )
                .await?;
        } else {
            self.transport
                .publish_scoped(claim.destination(), Some(claim.tenant()), envelope)
                .await?;
        }
        if let Some(observer) = &self.fault_observer {
            observer.sent(claim.tenant(), envelope);
        }
        Ok(())
    }

    async fn outbox_clock(&self, database_clock: bool) -> Result<DateTime<Utc>, Error> {
        if database_clock {
            Ok(sqlx::query_scalar("SELECT clock_timestamp()")
                .fetch_one(&self.store.pool)
                .await?)
        } else {
            Ok(Utc::now())
        }
    }

    async fn transfer_to_same_store(
        &self,
        claim: &Claim,
        envelope: &Envelope,
        database_clock: bool,
    ) -> Result<(), Error> {
        let now = self.outbox_clock(database_clock).await?;
        let mut scope = self.store.execution(claim, now).await?;
        sqlx::query("SELECT set_config('statement_timeout', $1, true)")
            .bind(self.policy.timeout().as_millis().to_string())
            .execute(scope.connection())
            .await?;
        let (expires_at, partition_key) =
            sqlx::query_as("SELECT expires_at,partition_key FROM raddle_jobs WHERE id=$1")
                .bind(claim.id())
                .fetch_one(scope.connection())
                .await?;
        let mut delivery = Delivery::new(DeliveryKind::Local, claim.destination(), now);
        delivery.expires_at = expires_at;
        delivery.partition_key = partition_key;
        delivery.max_attempts = claim.max_attempts as u32;
        // Scope accounts for the outgoing slot and commits its completion
        // with the inbox admission. A committed transfer cannot be rescheduled.
        scope
            .stage_received(claim.source(), claim.tenant(), envelope, &[delivery])
            .await?;
        let completed_at = if database_clock {
            sqlx::query_scalar("SELECT clock_timestamp()")
                .fetch_one(scope.connection())
                .await?
        } else {
            Utc::now()
        };
        scope.commit(completed_at).await
    }
}

fn finish_batch(count: usize, results: Vec<Result<(), Error>>) -> Result<usize, Error> {
    for result in results {
        match result {
            // Queued executions and publications outside a transaction can
            // lose ownership. Fencing leaves their successor claim untouched.
            Ok(()) | Err(Error::StaleClaim) => {}
            Err(error) => return Err(error),
        }
    }
    Ok(count)
}

#[cfg(test)]
mod tests {
    use crate::Error;

    use super::finish_batch;

    #[test]
    fn ownership_loss_in_any_result_position_counts_observed_claims() {
        // buffer_unordered produces completion order, not claim/input order.
        for stale in 0..3 {
            let results = (0..3)
                .map(|index| {
                    if index == stale {
                        Err(Error::StaleClaim)
                    } else {
                        Ok(())
                    }
                })
                .collect();
            assert!(matches!(finish_batch(3, results), Ok(3)));
        }
        assert!(matches!(
            finish_batch(2, vec![Err(Error::StaleClaim), Err(Error::StaleClaim)]),
            Ok(2)
        ));
    }

    #[test]
    fn ownership_loss_never_hides_other_errors_in_any_result_order() {
        for stale in 0..3 {
            for failed in 0..3 {
                if stale == failed {
                    continue;
                }
                let results = (0..3)
                    .map(|index| match index {
                        index if index == stale => Err(Error::StaleClaim),
                        index if index == failed => Err(Error::Database(sqlx::Error::PoolClosed)),
                        _ => Ok(()),
                    })
                    .collect();
                assert!(matches!(finish_batch(3, results), Err(Error::Database(_))));
            }
        }
        for error in [
            Error::RollbackOnly,
            Error::Invalid("test"),
            Error::Capacity,
            Error::IdentityConflict,
        ] {
            assert!(finish_batch(2, vec![Err(Error::StaleClaim), Err(error)]).is_err());
        }
    }
}
