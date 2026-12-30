use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use raddle::routing::{EndpointAlias, WireMessageType};
use raddle::transport::{
    ReceiveEndpointMode, ReceiveGuard, ReceiveIdempotency, ReceiveIdempotencyError, Topic,
    TopicError, Transport, TransportError,
};
use raddle::wire::{Envelope, WireError, WireMessage};
use raddle::{ExecutionError, Request, Runtime};
use raddle_host::RuntimeMode;
use raddle_postgres::Store;
use tokio::sync::oneshot;

use crate::effects::Outgoing;
use crate::scoped::{self, Committed, Failure, Flush, ScopedHandler};
use crate::tracking::{ActivityTracker, PendingDelivery};
use crate::wiretap::WireTap;
use crate::{
    BoxFuture, EndpointObservation, LocalQueue, MessageContext, MessageStartAudit,
    ObservedOperation, QueueError, QueueMode, TrustedOrigin,
};

pub mod actors;
mod batch;
mod destinations;
pub mod diagnostics;
pub use destinations::{EndpointUriError, TopicDeliveryOptions};
mod external;
mod hosted_publish;
mod inline;
#[cfg(feature = "rabbitmq-receive")]
mod rabbit_receive;
#[cfg(feature = "rabbitmq-native-ack")]
mod rabbit_shard;
#[cfg(feature = "rabbitmq-hosted-system")]
mod rabbit_system;
mod response;
mod routed;
pub use routed::{
    AssignedNativeAck, InlineIngress, LocalBroadcast, NativeAckIngress, NativeAckProvider,
    ReceiveAdmission, ReceivingEndpoint,
};
mod serverless;
mod streaming;
#[cfg(feature = "rabbitmq-receive")]
pub use rabbit_receive::RabbitNativeAck;
#[cfg(feature = "rabbitmq-native-ack")]
pub use rabbit_shard::RabbitShardListener;
#[cfg(feature = "rabbitmq-hosted-system")]
pub use rabbit_system::{
    RabbitHostError, RabbitReplyAddress, RabbitReplyRoute, RabbitReplySettings,
};
pub use response::{MissingResponse, ReturnedMessages};
pub use serverless::OutboxTransport;
pub use streaming::{InputStream, LocalStream, StreamError, StreamOptions};

/// Application routing/admission failure, deliberately separate from typed handler errors.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum BusError {
    /// Send or remote invoke requires a configured route.
    #[error("message has no application route")]
    NoRoute,
    /// Remote request/reply requires exactly one configured destination.
    #[error("remote invocation has multiple destinations")]
    Ambiguous,
    /// A configured route cannot do request/reply or remote invocation is disabled.
    #[error("remote invocation is disabled or unavailable")]
    RemoteDisabled,
    /// The application bus was configured for local typed invocation only.
    #[error("messaging is disabled in mediator-only mode")]
    MessagingDisabled,
    /// Plain serverless messaging has neither background queues nor an outbox.
    #[error("managed durability is disabled in plain serverless mode")]
    ServerlessDurabilityDisabled,
    /// A remote peer reported handler failure (not a successful reply).
    #[error("remote handler failed")]
    RemoteFailure,
    /// The dispatch committed; any unconfirmed sends belong to outbox recovery.
    #[error("committed outbox dispatch is pending")]
    OutboxPending,
    /// Underlying confirmed transport error; acceptance may be uncertain.
    #[error("message transport failed")]
    Transport(#[from] TransportError),
    /// Host stop interrupted a non-durable send. External acceptance is unknown
    /// if publishing already began; the bus has no outbox entry to replay.
    #[error("volatile send interrupted by host shutdown")]
    SendInterrupted,
    /// An opt-in outgoing circuit is paused; no publish was attempted.
    #[error("volatile send circuit is paused")]
    SendingPaused,
    /// An opted-in endpoint deadline expired; remote acceptance may be uncertain.
    #[error("message endpoint deadline expired")]
    EndpointTimedOut,
    /// Invalid/duplicate/unsupported configuration; no partial registration is applied.
    #[error("invalid message bus configuration: {0}")]
    Invalid(&'static str),
    /// The receive idempotency option is invalid for the endpoint.
    #[error(transparent)]
    ReceiveIdempotency(#[from] ReceiveIdempotencyError),
    /// A return intent cannot atomically use an in-memory queue.
    #[error("atomic returned messages require durable routes")]
    NonAtomicRoute,
    /// Local queue admission failed.
    #[error("local queue admission failed")]
    Queue(#[from] QueueError),
    /// Policy queue refused invalid identity, closed custody or a full retained budget.
    #[error("policy queue admission failed")]
    Policy(#[from] raddle_policies::DriverError),
    /// Message encoding/decoding failed.
    #[error("message envelope failed validation")]
    Wire(#[from] WireError),
    /// Durable staging failed; the enclosing transaction was rolled back.
    #[error("durable message admission failed")]
    Storage(#[from] raddle_postgres::Error),
    /// Invalid routing startup or a failed plaintext projection for this input.
    #[error(transparent)]
    Routing(#[from] crate::routing::RoutingError),
    /// An explicit endpoint URI could not be resolved.
    #[error(transparent)]
    EndpointUri(#[from] EndpointUriError),
    /// An explicit topic or its options could not be admitted.
    #[error(transparent)]
    Topic(#[from] TopicError),
}

/// Local domain failures stay typed; remote failures are acknowledgements, not deserialized exceptions.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum InvokeError<E: std::error::Error + 'static> {
    /// Original typed local execution result.
    #[error("local invocation failed: {0}")]
    Local(#[from] ExecutionError<E>),
    /// Routing, remote negative acknowledgement or transport error.
    #[error("application invocation failed: {0}")]
    Bus(#[from] BusError),
    /// Total budget (including admission and middleware) expired.
    #[error("application invocation deadline expired")]
    TimedOut,
    /// The explicit invocation signal was cancelled.
    #[error("application invocation cancelled")]
    Cancelled,
}

/// Overrides for one invocation. Total execution defaults to 60 seconds; remote
/// request/reply waits at most 5 seconds unless explicitly overridden.
#[derive(Clone, Copy, Debug)]
pub struct InvokeOptions {
    /// Total admission/handler budget; None selects type/global default.
    pub timeout: Option<Duration>,
    /// Remote request/reply budget (also bounded by the total budget).
    pub remote_timeout: Duration,
    /// Explicitly forbid falling back to a remote peer.
    pub allow_remote: bool,
}
impl Default for InvokeOptions {
    fn default() -> Self {
        Self {
            timeout: None,
            remote_timeout: Duration::from_secs(5),
            allow_remote: true,
        }
    }
}

impl InvokeOptions {
    /// Limit a skip-while-running timer's remote wait to five seconds.
    /// Retains shorter budgets, local execution limits and remote routing policy.
    /// A timeout releases the caller; remote work may continue past the next tick.
    #[must_use]
    pub fn for_skip_while_running(mut self) -> Self {
        self.remote_timeout = self.remote_timeout.min(Duration::from_secs(5));
        self
    }
}

/// Explicit expiry for one Send or Publish, overriding configured defaults.
#[derive(Clone, Copy, Debug)]
pub enum DeliveryExpiration {
    /// An absolute UTC deadline.
    At(DateTime<Utc>),
    /// Time measured from the canonical envelope's creation.
    Within(Duration),
}

/// Changes to unauthenticated application headers. `None` removes a header.
pub type HeaderChanges = BTreeMap<String, Option<String>>;

/// Explicit metadata for an outgoing publication or returned intent.
#[derive(Clone, Debug, Default)]
pub struct DeliveryOptions {
    /// A deadline that overrides message and subscriber defaults.
    pub expiration: Option<DeliveryExpiration>,
    /// Overrides applied after configured header rules.
    pub headers: HeaderChanges,
}

type HeaderRule = Arc<dyn Fn(&Envelope) -> Result<HeaderChanges, WireError> + Send + Sync>;

/// Public request/reply transport adapter. Implementations correlate and clean up
/// late replies, authenticate responders, and return `RemoteFailure` for a negative
/// acknowledgement. Dropping this future must release its response registration.
pub trait RemoteInvoker: Send + Sync + 'static {
    /// Check any configured codecs for an explicit invocation before allocating
    /// a waiter. Adapters without a selected profile use ordinary wire decoding.
    fn preflight_invocation(
        &self,
        _destination: &str,
        _request: &Envelope,
        _reply: &WireMessageType,
    ) -> Result<(), BusError> {
        Ok(())
    }

    /// True only if the request receives its reply directly without a separate
    /// listener, for example as part of one HTTP exchange.
    fn replies_inline(&self) -> bool {
        false
    }

    /// Uses configured aliases only, never an inbound response URI as authority.
    fn request<'a>(
        &'a self,
        destination: &'a str,
        context: &'a MessageContext,
        reply_contract: &'a str,
    ) -> BoxFuture<'a, Result<Envelope, BusError>>;
}

pub(crate) trait Publisher: Send + Sync {
    fn preflight_publish(&self, destination: &str, tenant: &str) -> Result<(), TransportError>;

    fn discards(&self) -> bool {
        false
    }

    fn preflight_topic(
        &self,
        _destination: &str,
        _topic: &Topic,
        _envelope: &Envelope,
        _expires_at: Option<std::time::SystemTime>,
    ) -> Result<(), TopicError> {
        Err(TopicError::Unsupported)
    }

    fn publish_topic<'a>(
        &'a self,
        _destination: &'a str,
        _topic: &'a Topic,
        _tenant: &'a str,
        _envelope: &'a Envelope,
        _expires_at: Option<std::time::SystemTime>,
    ) -> BoxFuture<'a, Result<(), BusError>> {
        Box::pin(std::future::ready(Err(TopicError::Unsupported.into())))
    }

    fn publish_expiring<'a>(
        &'a self,
        _destination: &'a str,
        _envelope: &'a Envelope,
        _expires_at: std::time::SystemTime,
    ) -> BoxFuture<'a, Result<(), BusError>> {
        Box::pin(std::future::ready(Err(BusError::Invalid(
            "destination does not support direct delivery expiration",
        ))))
    }

    fn preflight_dispatch(
        &self,
        _destination: &str,
        _envelope: &Envelope,
    ) -> Result<(), TransportError> {
        Err(TransportError::Rejected)
    }

    fn publish<'a>(
        &'a self,
        destination: &'a str,
        tenant: Option<&'a str>,
        envelope: &'a Envelope,
    ) -> BoxFuture<'a, Result<(), BusError>>;
}

#[cfg(feature = "testkit")]
struct DiscardedPublication;

#[cfg(feature = "testkit")]
impl Publisher for DiscardedPublication {
    fn preflight_publish(&self, _: &str, _: &str) -> Result<(), TransportError> {
        Ok(())
    }

    fn discards(&self) -> bool {
        true
    }

    fn publish<'a>(
        &'a self,
        _: &'a str,
        _: Option<&'a str>,
        _: &'a Envelope,
    ) -> BoxFuture<'a, Result<(), BusError>> {
        Box::pin(std::future::ready(Err(TransportError::Rejected.into())))
    }
}

struct TypedPublisher<T>(T);
impl<T: Transport> Publisher for TypedPublisher<T> {
    fn preflight_publish(&self, destination: &str, tenant: &str) -> Result<(), TransportError> {
        self.0.preflight_publish(destination, Some(tenant))
    }

    fn preflight_topic(
        &self,
        destination: &str,
        topic: &Topic,
        envelope: &Envelope,
        expires_at: Option<std::time::SystemTime>,
    ) -> Result<(), TopicError> {
        self.0
            .preflight_topic(destination, topic, envelope, expires_at)
    }

    fn publish_topic<'a>(
        &'a self,
        destination: &'a str,
        topic: &'a Topic,
        tenant: &'a str,
        envelope: &'a Envelope,
        expires_at: Option<std::time::SystemTime>,
    ) -> BoxFuture<'a, Result<(), BusError>> {
        Box::pin(async move {
            Ok(self
                .0
                .publish_topic(destination, topic, tenant, envelope, expires_at)
                .await?)
        })
    }

    fn publish_expiring<'a>(
        &'a self,
        destination: &'a str,
        envelope: &'a Envelope,
        expires_at: std::time::SystemTime,
    ) -> BoxFuture<'a, Result<(), BusError>> {
        Box::pin(async move {
            if !self.0.supports_expiration() {
                return Err(BusError::Invalid(
                    "destination does not support direct delivery expiration",
                ));
            }
            Ok(self
                .0
                .publish_expiring(destination, envelope, expires_at)
                .await?)
        })
    }

    fn preflight_dispatch(
        &self,
        destination: &str,
        envelope: &Envelope,
    ) -> Result<(), TransportError> {
        self.0.preflight_dispatch(destination, envelope)
    }

    fn publish<'a>(
        &'a self,
        destination: &'a str,
        tenant: Option<&'a str>,
        envelope: &'a Envelope,
    ) -> BoxFuture<'a, Result<(), BusError>> {
        Box::pin(async move { Ok(self.0.publish_scoped(destination, tenant, envelope).await?) })
    }
}

#[derive(Clone)]
pub(crate) enum Endpoint {
    Local(LocalQueue),
    Policy(crate::PolicyQueue),
    Durable(Store),
    Remote(Arc<dyn Publisher>),
}
type Key = (String, u32);
type HandlerFn = Arc<
    dyn Fn(
            MessageContext,
            tokio::time::Instant,
            Option<DateTime<Utc>>,
            Option<PendingDelivery>,
        ) -> BoxFuture<'static, Result<HandlerOutcome, QueueError>>
        + Send
        + Sync,
>;

#[derive(Clone)]
struct Handler {
    execute: HandlerFn,
    trackable: bool,
}

struct HandlerOutcome {
    returned: Vec<Envelope>,
    pending: Option<PendingDelivery>,
}

/// Typed registration shared by routed Send/Publish and scoped invocation. Its
/// handler/resources are never retrieved through an untyped service locator.
pub struct ScopedRegistration<M, H> {
    pub(crate) handler: Arc<H>,
    pub(crate) store: Store,
    pub(crate) flush: Arc<dyn Flush>,
    pub(crate) marker: std::marker::PhantomData<fn(M)>,
}

/// Finite explicit registration; no service locator, scanning, reflection or code generation.
#[derive(Clone)]
pub struct BusBuilder {
    runtime: Runtime,
    actors: BTreeMap<Key, actors::Route>,
    mode: BusMode,
    pub(crate) endpoints: BTreeMap<String, Endpoint>,
    unknown_json: BTreeMap<String, (raddle::wire::EnvelopeLimits, BTreeSet<Key>)>,
    uri_schemes: BTreeMap<String, destinations::UriResolver>,
    pub(crate) endpoint_configuration:
        BTreeMap<String, crate::endpoint_policy::EndpointConfiguration>,
    pub(crate) endpoint_policies: Vec<crate::endpoint_policy::Policy>,
    pub(crate) routes: BTreeMap<Key, Vec<String>>,
    resolver: crate::routing::Resolver,
    pub(crate) routed_receivers: BTreeMap<Key, BTreeSet<String>>,
    handlers: BTreeMap<(String, Key), Handler>,
    remote: Option<Arc<dyn RemoteInvoker>>,
    #[cfg(feature = "testkit")]
    publication_stub: Option<Arc<dyn Publisher>>,
    response_routes: BTreeMap<(String, String), String>,
    timeout: Duration,
    timeouts: BTreeMap<Key, Duration>,
    invocation_policies:
        BTreeMap<std::any::TypeId, (raddle_policies::PolicySet, raddle_policies::ReplaySafety)>,
    allow_remote: bool,
    propagated: BTreeSet<String>,
    sender_service: Option<String>,
    execution: Option<LocalQueue>,
    pub(crate) combined: Vec<crate::handler_routing::CombinedHandlers>,
    pub(crate) selected_durable: BTreeMap<String, Key>,
    ordered_receivers: BTreeSet<String>,
    grouped_durable: BTreeMap<String, (raddle_postgres::grouping::Grouping, BTreeSet<Key>)>,
    grouped_remotes: BTreeSet<String>,
    partition_key_policy: crate::routing::PartitionKeyPolicy,
    endpoint_timeouts: BTreeMap<(String, Key), Duration>,
    message_expirations: BTreeMap<Key, TimeDelta>,
    subscriber_expirations: BTreeMap<String, TimeDelta>,
    subscriber_header_rules: BTreeMap<String, Vec<HeaderRule>>,
    message_header_rules: BTreeMap<Key, Vec<HeaderRule>>,
    endpoint_taps: BTreeMap<String, WireTap>,
    tracking_ignores: Vec<crate::tracking::ActivityFilter>,
}

#[derive(Clone)]
enum BusMode {
    Managed,
    Mediator,
    Serverless,
    ServerlessWithOutbox {
        store: Store,
        policy: raddle_postgres::RetryPolicy,
    },
}

impl BusBuilder {
    /// Keeps the low-level runtime's registration/typed domain results unchanged.
    pub fn new(runtime: Runtime) -> Self {
        Self {
            runtime,
            actors: BTreeMap::new(),
            mode: BusMode::Managed,
            endpoints: BTreeMap::new(),
            unknown_json: BTreeMap::new(),
            uri_schemes: BTreeMap::new(),
            endpoint_configuration: BTreeMap::new(),
            endpoint_policies: Vec::new(),
            routes: BTreeMap::new(),
            resolver: crate::routing::Resolver::default(),
            routed_receivers: BTreeMap::new(),
            handlers: BTreeMap::new(),
            remote: None,
            #[cfg(feature = "testkit")]
            publication_stub: None,
            response_routes: BTreeMap::new(),
            timeout: Duration::from_secs(60),
            timeouts: BTreeMap::new(),
            invocation_policies: BTreeMap::new(),
            allow_remote: true,
            propagated: BTreeSet::new(),
            sender_service: None,
            execution: None,
            combined: Vec::new(),
            selected_durable: BTreeMap::new(),
            ordered_receivers: BTreeSet::new(),
            grouped_durable: BTreeMap::new(),
            grouped_remotes: BTreeSet::new(),
            partition_key_policy: Default::default(),
            endpoint_timeouts: BTreeMap::new(),
            message_expirations: BTreeMap::new(),
            subscriber_expirations: BTreeMap::new(),
            subscriber_header_rules: BTreeMap::new(),
            message_header_rules: BTreeMap::new(),
            endpoint_taps: BTreeMap::new(),
            tracking_ignores: Vec::new(),
        }
    }

    /// Builds a local-only mediator. Typed invocation and local streams are
    /// available; endpoints, managed queues and outgoing messages are not.
    pub fn mediator_only(runtime: Runtime) -> Self {
        Self {
            mode: BusMode::Mediator,
            allow_remote: false,
            ..Self::new(runtime)
        }
    }

    /// Builds a plain serverless bus. External sends complete inline, known
    /// local publication targets are dropped, and broker reply listeners and
    /// durable intents are unavailable. Typed local invocation still runs.
    pub fn serverless(runtime: Runtime) -> Self {
        Self {
            mode: BusMode::Serverless,
            allow_remote: false,
            ..Self::new(runtime)
        }
    }

    fn require_messaging(&self) -> Result<(), BusError> {
        if matches!(self.mode, BusMode::Mediator) {
            return Err(BusError::MessagingDisabled);
        }
        Ok(())
    }

    fn require_managed_durability(&self) -> Result<(), BusError> {
        self.require_messaging()?;
        if matches!(self.mode, BusMode::Serverless) {
            return Err(BusError::ServerlessDurabilityDisabled);
        }
        Ok(())
    }

    fn validate_endpoint(&self, name: &str) -> Result<(), BusError> {
        raddle::SubscriptionName::try_new(name)
            .map_err(|_| BusError::Invalid("invalid endpoint name"))?;
        if self.endpoints.len() + self.ordered_receivers.len() >= 256
            || self.endpoints.contains_key(name)
            || self.ordered_receivers.contains(name)
        {
            return Err(BusError::Invalid("duplicate endpoint or capacity exceeded"));
        }
        Ok(())
    }

    fn endpoint(&mut self, name: &str, endpoint: Endpoint) -> Result<(), BusError> {
        self.require_messaging()?;
        if let BusMode::ServerlessWithOutbox { store, .. } = &self.mode {
            match &endpoint {
                Endpoint::Remote(_) => {}
                Endpoint::Durable(target) if store.shares_pool(target) => {}
                _ => {
                    return Err(BusError::Invalid(
                        "serverless outbox requires its bound store",
                    ));
                }
            }
        }
        if let Endpoint::Local(queue) = &endpoint
            && let Some(slots) = queue.slot_set()
        {
            for existing in self.endpoints.values() {
                if let Endpoint::Local(other) = existing
                    && let Some(other) = other.slot_set()
                    && slots.domain() == other.domain()
                    && !Arc::ptr_eq(slots, other)
                {
                    return Err(BusError::Invalid(
                        "slot domain already has a different execution owner",
                    ));
                }
            }
        }
        self.validate_endpoint(name)?;
        #[cfg(feature = "testkit")]
        let endpoint = match (&self.publication_stub, endpoint) {
            (Some(stub), Endpoint::Remote(publisher)) if !publisher.discards() => {
                Endpoint::Remote(Arc::clone(stub))
            }
            (_, endpoint) => endpoint,
        };
        self.endpoints.insert(name.to_owned(), endpoint);
        self.endpoint_configuration
            .insert(name.to_owned(), Default::default());
        Ok(())
    }
    /// Adds an inline/buffered named local queue. Attach its runner to the host separately.
    pub fn local(&mut self, name: &str, queue: LocalQueue) -> Result<(), BusError> {
        self.endpoint(name, Endpoint::Local(queue))
    }

    /// Registers a local queue using settings shared with transport endpoints.
    /// An in-memory idempotency option is invalid here; configure it when
    /// binding the transport to the receiving endpoint instead.
    pub fn local_with_idempotency(
        &mut self,
        name: &str,
        queue: LocalQueue,
        settings: Option<ReceiveIdempotency>,
    ) -> Result<(), BusError> {
        ReceiveGuard::new(name, ReceiveEndpointMode::Local, settings)?;
        self.local(name, queue)
    }
    /// Installs an explicitly registered typed-error policy queue. Attach its
    /// sole runner to Host; Send/Publish acknowledge bounded volatile custody.
    pub fn policy_queue(&mut self, queue: crate::PolicyQueue) -> Result<(), BusError> {
        let name = queue.name().to_owned();
        let capture = queue.unknown_json.clone();
        self.endpoint(&name, Endpoint::Policy(queue))?;
        if let Some(capture) = capture {
            self.unknown_json.insert(name, capture);
        }
        Ok(())
    }
    /// Adds PostgreSQL custody, using the alias as an independent subscription.
    /// Register the matching handler on `DurableEndpoint` and attach it to the host.
    pub fn durable(&mut self, name: &str, store: Store) -> Result<(), BusError> {
        self.endpoint(name, Endpoint::Durable(store))
    }

    /// Register an ordinary policy inbox after configuring its handlers. With
    /// `no_handlers()` enabled, freeze that inventory so raw JSON is retained
    /// only for unregistered contracts. Attach this same endpoint to Host.
    pub fn durable_policy(
        &mut self,
        endpoint: &mut crate::DurableEndpoint,
    ) -> Result<(), BusError> {
        if endpoint.policies.is_none() || endpoint.grouping.is_some() {
            return Err(BusError::Invalid(
                "expected an ordinary durable policy endpoint",
            ));
        }
        self.durable(&endpoint.name, endpoint.store.clone())?;
        if let Some(limits) = endpoint.unknown.get_mut().tracking_limits() {
            endpoint.capture_frozen = true;
            self.unknown_json.insert(
                endpoint.name.clone(),
                (limits, endpoint.contracts().cloned().collect()),
            );
        }
        Ok(())
    }

    /// Enroll a concrete hosted receiver for grouped custody. Register its
    /// handlers first, and attach the endpoint itself to the application host.
    pub fn partitioned_durable(
        &mut self,
        endpoint: &crate::DurableEndpoint,
    ) -> Result<(), BusError> {
        let grouping = endpoint
            .grouping
            .clone()
            .ok_or(BusError::Invalid("missing PostgreSQL grouping"))?;
        let contracts: BTreeSet<_> = endpoint.contracts().cloned().collect();
        if contracts.is_empty() {
            return Err(BusError::Invalid(
                "grouped durable endpoint has no handlers",
            ));
        }
        self.grouped_endpoint(&endpoint.name, endpoint.store.clone(), grouping, contracts)
    }

    /// Enroll a named grouped batch subscription consumed through `BatchStore`.
    /// Ordinary workers cannot claim its originals. Route this element type to
    /// the alias, and drive assembly and execution on the matching batch owner.
    pub fn partitioned_batch<M: WireMessage>(
        &mut self,
        name: &str,
        store: Store,
        grouping: raddle_postgres::grouping::Grouping,
    ) -> Result<(), BusError> {
        if grouping.mode() != raddle_postgres::grouping::Mode::Batch {
            return Err(BusError::Invalid(
                "grouped batch requires batch custody mode",
            ));
        }
        let contract = key::<M>()?;
        self.grouped_endpoint(name, store, grouping, BTreeSet::from([contract]))
    }

    pub(crate) fn ordered_input<M: WireMessage>(
        &mut self,
        input: &str,
        store: Store,
        grouping: raddle_postgres::grouping::Grouping,
        owners: &crate::handler_routing::DispatchOwners,
    ) -> Result<(), BusError> {
        self.grouped_endpoint(input, store, grouping, BTreeSet::from([key::<M>()?]))?;
        self.selected_durable.insert(input.to_owned(), key::<M>()?);
        for (alias, _) in &owners.durable {
            self.validate_endpoint(alias)?;
            // Receiving aliases cannot also accept an unexpanded publication.
            self.ordered_receivers.insert(alias.clone());
        }
        self.ensure_route::<M>(input)
    }

    fn grouped_endpoint(
        &mut self,
        name: &str,
        store: Store,
        grouping: raddle_postgres::grouping::Grouping,
        contracts: BTreeSet<Key>,
    ) -> Result<(), BusError> {
        if matches!(self.mode, BusMode::ServerlessWithOutbox { .. }) {
            return Err(BusError::Invalid(
                "serverless outbox does not run grouped workers",
            ));
        }
        if self.grouped_durable.values().any(|(existing, _)| {
            existing.domain() == grouping.domain() && existing.slot_count() != grouping.slot_count()
        }) {
            return Err(BusError::Invalid(
                "durable grouping domain has conflicting slot counts",
            ));
        }
        self.durable(name, store)?;
        self.grouped_durable
            .insert(name.to_owned(), (grouping, contracts));
        Ok(())
    }
    /// Adds a confirmed transport adapter. Encryption can wrap this typed Transport boundary.
    pub fn remote<T: Transport + 'static>(
        &mut self,
        name: &str,
        transport: T,
    ) -> Result<(), BusError> {
        self.endpoint(name, Endpoint::Remote(Arc::new(TypedPublisher(transport))))
    }

    /// Register a managed publisher for compiled grouping on typed sends and
    /// publications. The adapter must accept the exact resolved dispatch,
    /// including a missing group, before any sibling takes custody.
    /// This does not enroll a receiver or authorize forwarding received dispatch.
    pub fn grouped_remote<T: Transport + 'static>(
        &mut self,
        name: &str,
        transport: T,
    ) -> Result<(), BusError> {
        if !matches!(self.mode, BusMode::Managed) {
            return Err(BusError::Invalid(
                "grouped publisher requires a managed bus",
            ));
        }
        self.remote(name, transport)?;
        self.grouped_remotes.insert(name.to_owned());
        Ok(())
    }

    /// Registers a test alias that deliberately discards direct publications.
    /// No provider is constructed, no custody is acknowledged, and the alias
    /// cannot be staged in an outbox. Request/reply configuration is separate.
    #[cfg(feature = "testkit")]
    pub fn discard_direct_publications(&mut self, name: &str) -> Result<(), BusError> {
        if matches!(self.mode, BusMode::ServerlessWithOutbox { .. }) {
            return Err(BusError::NonAtomicRoute);
        }
        self.endpoint(name, Endpoint::Remote(Arc::new(DiscardedPublication)))
    }

    /// Opens and registers a direct publication adapter during bus setup.
    /// Disabled messaging and invalid aliases are rejected before opening the adapter. An active
    /// testkit publication stub is installed without calling `connect`.
    pub async fn remote_with<T, F, Fut>(&mut self, name: &str, connect: F) -> Result<(), BusError>
    where
        T: Transport + 'static,
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<T, TransportError>>,
    {
        self.require_messaging()?;
        self.validate_endpoint(name)?;
        #[cfg(feature = "testkit")]
        if let Some(stub) = &self.publication_stub {
            return self.endpoint(name, Endpoint::Remote(Arc::clone(stub)));
        }
        self.remote(name, connect().await?)
    }

    /// Adds a volatile remote Send/Publish route observing the supplied Host.
    /// Shutdown interrupts unconfirmed sends without sampling the circuit.
    /// There is no automatic retry. An optional dedicated sending circuit
    /// serializes sends for this route and refuses admission while paused.
    /// The caller owns the send future; use a Host service for joined shutdown.
    pub fn remote_for_host<T: Transport + 'static>(
        &mut self,
        name: &str,
        transport: T,
        host: &raddle_host::HostHandle,
        circuit: Option<raddle_policies::CircuitBreaker>,
    ) -> Result<(), BusError> {
        if matches!(self.mode, BusMode::ServerlessWithOutbox { .. }) {
            return Err(BusError::Invalid(
                "serverless outbox requires a confirmed transport",
            ));
        }
        self.endpoint(
            name,
            Endpoint::Remote(Arc::new(hosted_publish::HostedPublisher::new(
                transport,
                host.subscribe_shutdown(),
                circuit,
            ))),
        )
    }
    /// Replaces direct bus publications for all current and future remote
    /// aliases except explicit discard aliases. Routing plans and local handlers
    /// still apply. Remote requests use their own invoker, and the fixture owns
    /// its listeners and outbox senders.
    /// Use [`Self::remote_with`] to skip the connection factory during setup.
    #[cfg(feature = "testkit")]
    pub fn stub_remote_publications(&mut self, replacement: impl Transport + 'static) {
        let stub: Arc<dyn Publisher> = Arc::new(TypedPublisher(replacement));
        for endpoint in self.endpoints.values_mut() {
            if let Endpoint::Remote(publisher) = endpoint
                && !publisher.discards()
            {
                *publisher = Arc::clone(&stub);
            }
        }
        self.publication_stub = Some(stub);
    }

    /// Sets the public remote invocation adapter and global remote fallback switch.
    /// A mediator-only builder never installs the adapter. Plain serverless
    /// permits adapters that can complete without a reply listener.
    pub fn remote_invoker(&mut self, remote: Arc<dyn RemoteInvoker>, enabled: bool) {
        let supported = match self.mode {
            BusMode::Managed => true,
            BusMode::Mediator => false,
            BusMode::Serverless | BusMode::ServerlessWithOutbox { .. } => remote.replies_inline(),
        };
        if supported {
            self.remote = Some(remote);
        }
        self.allow_remote = enabled && supported;
    }
    /// Sets a global deadline, validated before freezing configuration.
    pub fn timeout(&mut self, timeout: Duration) -> Result<(), BusError> {
        validate_timeout(timeout)?;
        self.timeout = timeout;
        Ok(())
    }
    /// Sets an exact stable contract override, not a diagnostic type-name rule.
    pub fn message_timeout<M: WireMessage>(&mut self, timeout: Duration) -> Result<(), BusError> {
        validate_timeout(timeout)?;
        self.timeouts.insert(key::<M>()?, timeout);
        Ok(())
    }

    /// Sets a delivery TTL for this exact contract and version. It overrides
    /// subscriber defaults and is independent of the handler execution budget.
    pub fn message_deliver_within<M: WireMessage>(
        &mut self,
        ttl: Duration,
    ) -> Result<(), BusError> {
        self.message_expirations
            .insert(key::<M>()?, delivery_delta(ttl)?);
        Ok(())
    }

    /// Sets a fallback delivery TTL for one configured local subscriber.
    pub fn subscriber_deliver_within(&mut self, name: &str, ttl: Duration) -> Result<(), BusError> {
        if !matches!(
            self.endpoints.get(name),
            Some(Endpoint::Local(_) | Endpoint::Durable(_))
        ) {
            return Err(BusError::Invalid(
                "subscriber does not support delivery expiration",
            ));
        }
        self.subscriber_expirations
            .insert(name.to_owned(), delivery_delta(ttl)?);
        Ok(())
    }

    /// Appends a pure outgoing application-header rule for a configured
    /// subscriber. It runs before message rules and explicit call overrides.
    pub fn subscriber_header_rule(
        &mut self,
        name: &str,
        rule: impl Fn(&Envelope) -> Result<HeaderChanges, WireError> + Send + Sync + 'static,
    ) -> Result<(), BusError> {
        if !self.endpoints.contains_key(name) {
            return Err(BusError::Invalid("unknown header-rule subscriber"));
        }
        self.subscriber_header_rules
            .entry(name.into())
            .or_default()
            .push(Arc::new(rule));
        Ok(())
    }

    /// Appends a pure outgoing application-header rule for this exact message
    /// contract and version. A projected route uses the projected contract.
    pub fn message_header_rule<M: WireMessage>(
        &mut self,
        rule: impl Fn(&Envelope) -> Result<HeaderChanges, WireError> + Send + Sync + 'static,
    ) -> Result<(), BusError> {
        self.message_header_rules
            .entry(key::<M>()?)
            .or_default()
            .push(Arc::new(rule));
        Ok(())
    }

    /// Labels ordinary direct and routed remote publications from this bus.
    /// This is diagnostic metadata only, never an authenticated identity.
    /// Requires messaging mode and a nonblank name of at most 128 bytes with
    /// no control characters. A later valid call replaces the previous label.
    pub fn sender_service(&mut self, name: &str) -> Result<(), BusError> {
        self.require_messaging()?;
        if name.trim().is_empty() || name.len() > 128 || name.chars().any(char::is_control) {
            return Err(BusError::Invalid("invalid sender service name"));
        }
        self.sender_service = Some(name.to_owned());
        Ok(())
    }

    /// Allowlists one application header for outgoing correlation propagation.
    pub fn propagate_header(&mut self, name: &str) -> Result<(), BusError> {
        if matches!(name, response::RESPONSE_TO | response::REQUIRED_RESPONSE) {
            return Err(BusError::Invalid("response headers cannot be propagated"));
        }
        if name.is_empty()
            || name.len() > 64
            || !name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        {
            return Err(BusError::Invalid("invalid propagated header name"));
        }
        if self.propagated.len() >= 32 {
            return Err(BusError::Invalid("header capacity exceeded"));
        }
        self.propagated.insert(name.to_owned());
        Ok(())
    }
    /// Adds one exact contract-to-endpoint route, with at most 16 destinations.
    pub fn route<M: WireMessage>(&mut self, endpoint: &str) -> Result<(), BusError> {
        self.route_key(key::<M>()?, endpoint)
    }

    /// Routes an exact runtime contract. Shares destinations, limits and duplicate
    /// checks with [`Self::route`]; the endpoint must already be configured.
    pub fn route_contract(
        &mut self,
        contract: &WireMessageType,
        endpoint: &str,
    ) -> Result<(), BusError> {
        self.route_key(contract_key(contract), endpoint)
    }

    fn route_key(&mut self, key: Key, endpoint: &str) -> Result<(), BusError> {
        if !self.endpoints.contains_key(endpoint) {
            return Err(BusError::Invalid("unknown endpoint"));
        }
        if self.routes.len() >= 1024 && !self.routes.contains_key(&key) {
            return Err(BusError::Invalid("route capacity exceeded"));
        }
        let routes = self.routes.entry(key).or_default();
        if routes.len() >= 16 || routes.iter().any(|route| route == endpoint) {
            return Err(BusError::Invalid("duplicate route or fanout exceeded"));
        }
        routes.push(endpoint.to_owned());
        Ok(())
    }
    pub(crate) fn ensure_route<M: WireMessage>(&mut self, endpoint: &str) -> Result<(), BusError> {
        if self
            .routes
            .get(&key::<M>()?)
            .is_some_and(|routes| routes.iter().any(|name| name == endpoint))
        {
            return Ok(());
        }
        self.route::<M>(endpoint)
    }
    pub(crate) fn route_names<M: WireMessage>(&self) -> Result<Vec<String>, BusError> {
        Ok(self.routes.get(&key::<M>()?).cloned().unwrap_or_default())
    }
    pub(crate) fn has_endpoint_handler<M: WireMessage>(
        &self,
        endpoint: &str,
    ) -> Result<bool, BusError> {
        Ok(self
            .handlers
            .contains_key(&(endpoint.to_owned(), key::<M>()?))
            || self.selected_durable.get(endpoint) == Some(&key::<M>()?))
    }
    pub(crate) fn handler_timeout<M: WireMessage>(&self) -> Result<Duration, BusError> {
        Ok(self
            .timeouts
            .get(&key::<M>()?)
            .copied()
            .unwrap_or(self.timeout))
    }
    pub(crate) fn endpoint_timeout<M: WireMessage>(
        &mut self,
        endpoint: &str,
        timeout: Duration,
    ) -> Result<(), BusError> {
        validate_timeout(timeout)?;
        self.endpoint_timeouts
            .insert((endpoint.to_owned(), key::<M>()?), timeout);
        Ok(())
    }
    /// Observes outcomes at one registered local, remote, or durable endpoint.
    ///
    /// A local tap sees the ordinary typed handler's returned result, before
    /// admitting any returned messages. A remote tap sees the direct transport
    /// publisher's result. A durable tap sees each attempt on a worker bound
    /// with `message_bus`. Local and remote admission, decoding errors and
    /// interrupted waits do not report an outcome. A callback panic does not
    /// change the result; use a short synchronous callback like `try_send`.
    pub fn wire_tap(
        &mut self,
        endpoint: &str,
        tap: impl Fn(EndpointObservation) + Send + Sync + 'static,
    ) -> Result<(), BusError> {
        if !matches!(
            self.endpoints.get(endpoint),
            Some(Endpoint::Local(_) | Endpoint::Remote(_) | Endpoint::Durable(_))
        ) || self.endpoint_taps.contains_key(endpoint)
        {
            return Err(BusError::Invalid(
                "wire tap requires a unique local, remote or durable registration",
            ));
        }
        self.endpoint_taps
            .insert(endpoint.to_owned(), Arc::new(tap));
        Ok(())
    }

    /// Explicit typed local handler. Returned failures affect only this queued job.
    pub fn handle<M, F, Fut>(&mut self, endpoint: &str, handler: F) -> Result<(), BusError>
    where
        M: WireMessage,
        F: Fn(M, MessageContext) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<(), QueueError>> + Send + 'static,
    {
        self.register_handler(endpoint, move |message, context| {
            let handled = handler(message, context);
            async move { handled.await.map(|()| Vec::new()) }
        })
    }

    /// Registers one local handler for an exact runtime contract. A typed handler
    /// for the same endpoint and contract is a duplicate. Configure routes separately.
    ///
    /// Protected framing fails before the handler starts. Read the JSON body with
    /// [`Envelope::plaintext_payload`]. As with [`Self::handle`], cancellation or
    /// timeout drops unfinished work, without reversing earlier effects.
    pub fn handle_contract<F, Fut>(
        &mut self,
        endpoint: &str,
        contract: &WireMessageType,
        handler: F,
    ) -> Result<(), BusError>
    where
        F: Fn(MessageContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), QueueError>> + Send + 'static,
    {
        self.register_local(
            endpoint,
            || Ok(contract_key(contract)),
            Envelope::require_plaintext,
            move |(), context| {
                let handled = handler(context);
                async move { handled.await.map(|()| Vec::new()) }
            },
        )
    }

    /// Registers an ordinary local handler with opt-in business-member logging.
    ///
    /// The audit runs after decoding, when the admitted handler starts. It is
    /// independent of the handler outcome and of endpoint observations.
    pub fn handle_with_start_audit<M, F, Fut>(
        &mut self,
        endpoint: &str,
        audit: MessageStartAudit<M>,
        handler: F,
    ) -> Result<(), BusError>
    where
        M: WireMessage,
        F: Fn(M, MessageContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), QueueError>> + Send + 'static,
    {
        let audit = Arc::new(audit);
        let handler = Arc::new(handler);
        self.handle(endpoint, move |message, context| {
            let audit = Arc::clone(&audit);
            let handler = Arc::clone(&handler);
            // Keep the log inside the future: a cancelled or expired admission
            // can discard it without starting the handler.
            async move {
                audit.record(&message, context.envelope());
                handler(message, context).await
            }
        })
    }

    fn register_handler<M, F, Fut>(&mut self, endpoint: &str, handler: F) -> Result<(), BusError>
    where
        M: WireMessage,
        F: Fn(M, MessageContext) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<Vec<Envelope>, QueueError>> + Send + 'static,
    {
        self.register_local(endpoint, key::<M>, Envelope::decode::<M>, handler)
    }

    fn register_local<M, F, Fut>(
        &mut self,
        endpoint: &str,
        message_key: impl FnOnce() -> Result<Key, BusError>,
        decode: impl Fn(&Envelope) -> Result<M, WireError> + Copy + Send + Sync + 'static,
        handler: F,
    ) -> Result<(), BusError>
    where
        M: Send + 'static,
        F: Fn(M, MessageContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Vec<Envelope>, QueueError>> + Send + 'static,
    {
        if !matches!(self.endpoints.get(endpoint), Some(Endpoint::Local(_))) {
            return Err(BusError::Invalid("handler needs a local endpoint"));
        }
        let key = (endpoint.to_owned(), message_key()?);
        if self.handlers.contains_key(&key) {
            return Err(BusError::Invalid("duplicate handler"));
        }
        let handler = Arc::new(handler);
        let endpoint: Arc<str> = Arc::from(endpoint);
        let execute: HandlerFn = Arc::new(move |context, deadline, _expires_at, pending| {
            let handler = Arc::clone(&handler);
            let endpoint = Arc::clone(&endpoint);
            Box::pin(async move {
                let message = decode(context.envelope()).map_err(|_| QueueError::Handler)?;
                let observation = context
                    .bus()
                    .and_then(|bus| bus.1.received(&endpoint, &context, None));
                let tap = context
                    .bus()
                    .and_then(|bus| bus.0.endpoint_taps.get(endpoint.as_ref()))
                    .map(|tap| {
                        (
                            Arc::clone(tap),
                            EndpointObservation::new(
                                &endpoint,
                                context.envelope(),
                                ObservedOperation::Handle,
                            ),
                        )
                    });
                let cancellation = context.cancellation().clone();
                let execution = async {
                    tokio::select! {
                        biased;
                        () = cancellation.cancelled() => Err(QueueError::Cancelled),
                        _ = tokio::time::sleep_until(deadline) => {
                            cancellation.cancel();
                            Err(QueueError::Handler)
                        }
                        result = async {
                            #[cfg(feature = "rabbitmq-receive")]
                            if let Some(trace) =
                                context.local_data::<crate::receive_telemetry::ReceiveTrace>()
                            {
                                trace.record_handler_start();
                            }
                            handler(message, context).await
                        } => {
                            if let Some((tap, event)) = tap {
                                event.record(&tap, result.is_ok());
                            }
                            result
                        },
                    }
                };
                let result = if let Some(observation) = observation {
                    let result = crate::queue::handler_result(execution).await;
                    observation.finished(result.as_ref().map(|_| ()).map_err(|&error| error));
                    result
                } else {
                    execution.await
                };
                match result {
                    Ok(returned) => Ok(HandlerOutcome { returned, pending }),
                    Err(error) => {
                        if let Some(pending) = pending {
                            pending.finished(false);
                        }
                        Err(error)
                    }
                }
            })
        });
        self.handlers.insert(
            key,
            Handler {
                execute,
                trackable: true,
            },
        );
        Ok(())
    }

    /// Excludes matching decoded handler observations from test sessions by default. The
    /// predicate receives the local endpoint alias and original message context.
    /// It is evaluated only during tracking and never changes routing or handler
    /// execution. Sessions can opt in to this bus's ignored traffic.
    pub fn ignore_tracking(
        &mut self,
        predicate: impl Fn(&str, &MessageContext) -> bool + Send + Sync + 'static,
    ) -> &mut Self {
        self.tracking_ignores.push(Arc::new(predicate));
        self
    }
    /// Registers a scoped transactional handler on a buffered endpoint. Routed
    /// messages automatically execute phases and returned work; the typed handle
    /// invokes exactly the same registration and preserves its reply/error types.
    pub fn scoped<M, H>(
        &mut self,
        endpoint: &str,
        handler: Arc<H>,
        store: Store,
        flush: Arc<dyn Flush>,
    ) -> Result<ScopedRegistration<M, H>, BusError>
    where
        M: WireMessage,
        H: ScopedHandler<M>,
    {
        if !matches!(self.endpoints.get(endpoint), Some(Endpoint::Local(queue)) if queue.mode() == QueueMode::Buffered && !queue.is_partitioned())
        {
            return Err(BusError::Invalid(
                "scoped routes require managed buffered execution",
            ));
        }
        let key = (endpoint.to_owned(), key::<M>()?);
        if self.handlers.contains_key(&key) {
            return Err(BusError::Invalid("duplicate handler"));
        }
        let registration = ScopedRegistration {
            handler: Arc::clone(&handler),
            store: store.clone(),
            flush: Arc::clone(&flush),
            marker: std::marker::PhantomData,
        };
        self.handlers.insert(
            key,
            Handler {
                trackable: false,
                execute: Arc::new(move |context, deadline, expires_at, pending| {
                    let handler = Arc::clone(&handler);
                    let store = store.clone();
                    let flush = Arc::clone(&flush);
                    Box::pin(async move {
                        let scope = store.begin().await.map_err(|_| QueueError::Handler)?;
                        // Acquiring the transaction can outlast delivery eligibility.
                        // Check before scoped::run decodes or constructs user resources.
                        if expires_at.is_some_and(|at| at <= Utc::now()) {
                            scope.rollback().await.map_err(|_| QueueError::Handler)?;
                            if context.cancellation().is_cancelled() {
                                return Err(QueueError::Cancelled);
                            }
                            if tokio::time::Instant::now() >= deadline {
                                context.cancellation().cancel();
                                return Err(QueueError::Handler);
                            }
                            return Ok(HandlerOutcome {
                                returned: Vec::new(),
                                pending,
                            });
                        }
                        scoped::run::<M, H>(handler, scope, context, deadline, flush, |_| ())
                            .await
                            .map(|_| HandlerOutcome {
                                returned: Vec::new(),
                                pending,
                            })
                            .map_err(|error| {
                                if matches!(error, Failure::Cancelled) {
                                    QueueError::Cancelled
                                } else {
                                    QueueError::Handler
                                }
                            })
                    })
                }),
            },
        );
        Ok(registration)
    }

    /// Designates a separate bounded host-owned admission queue for scoped Invoke.
    pub fn execution_queue(&mut self, queue: LocalQueue) -> Result<(), BusError> {
        self.require_managed_durability()?;
        if !matches!(self.mode, BusMode::Managed)
            || queue.mode() != QueueMode::Buffered
            || queue.is_partitioned()
        {
            return Err(BusError::Invalid(
                "scoped execution requires managed buffering",
            ));
        }
        self.execution = Some(queue);
        Ok(())
    }
    /// Freezes registrations. This opens no connections and starts no tasks.
    pub fn build(mut self) -> MessageBus {
        self.resolver = crate::routing::Resolver::legacy(&self.routes);
        self.freeze_endpoint_policies();
        MessageBus::from_builder(self)
    }
}

/// Application bus. Configuration is immutable and all asynchronous local work is
/// owned by explicit host-attached queues. No global singleton is introduced.
#[derive(Clone)]
pub struct MessageBus(Arc<BusBuilder>, Arc<ActivityTracker>);

impl std::fmt::Debug for MessageBus {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("MessageBus")
            .field("endpoints", &self.0.endpoints.len())
            .field("routes", &self.0.routes.len())
            .finish_non_exhaustive()
    }
}

impl MessageBus {
    fn from_builder(mut builder: BusBuilder) -> Self {
        let tracker = ActivityTracker::new(std::mem::take(&mut builder.tracking_ignores));
        Self(Arc::new(builder), Arc::new(tracker))
    }

    /// Verifies that this bus and host can be paired for node broadcast.
    /// Balanced and Solo hosts use a managed bus. Serverless hosts use their
    /// matching plain or outbox bus. Mediator-only and other modes refuse.
    pub fn check_node_broadcast_mode(&self, mode: RuntimeMode) -> Result<(), BusError> {
        self.0.require_messaging()?;
        if mode == RuntimeMode::MediatorOnly {
            return Err(BusError::MessagingDisabled);
        }
        match (mode, &self.0.mode) {
            (RuntimeMode::Balanced | RuntimeMode::Solo, BusMode::Managed)
            | (RuntimeMode::Serverless, BusMode::Serverless)
            | (RuntimeMode::ServerlessWithOutbox, BusMode::ServerlessWithOutbox { .. }) => Ok(()),
            _ => Err(BusError::Invalid("broadcast bus and host modes differ")),
        }
    }

    /// Starts a test session for [`BusBuilder::handle`] and ordinary PostgreSQL
    /// handlers bound with [`crate::DurableEndpoint::message_bus`].
    /// Bus clones share one active session, and
    /// dropping it stops recording without stopping the bus. Use
    /// [`crate::tracking::TrackedSession::also_track`] to enroll another bus.
    pub fn track_activity(&self) -> Result<crate::tracking::TrackedSession, BusError> {
        self.track_activity_with(crate::tracking::TrackingOptions::default())
    }

    /// Starts tracking with explicit options that apply to all buses enrolled
    /// in the session. Each bus supplies its own default ignore predicates.
    pub fn track_activity_with(
        &self,
        options: crate::tracking::TrackingOptions,
    ) -> Result<crate::tracking::TrackedSession, BusError> {
        self.1.start(options)
    }

    pub(crate) fn activity_tracker(&self) -> &Arc<ActivityTracker> {
        &self.1
    }

    pub(crate) fn durable_attempt_tap(
        &self,
        endpoint: &str,
        context: &MessageContext,
    ) -> Option<(crate::EndpointObservation, crate::wiretap::WireTap)> {
        if !matches!(self.0.endpoints.get(endpoint), Some(Endpoint::Durable(_))) {
            return None;
        }
        let tap = self.0.endpoint_taps.get(endpoint)?;
        let observation = crate::EndpointObservation::new(
            endpoint,
            context.envelope(),
            crate::ObservedOperation::DurableHandle,
        );
        Some((observation, Arc::clone(tap)))
    }

    /// Waits for [`crate::CommandCompleted`] from the local request handler or
    /// one remote invocation route. Local errors stay typed; remote failures
    /// are bus errors. Timeout or dropping the wait does not undo remote work.
    /// Use `invoke_with` or `invoke_context` for deadlines or cancellation.
    pub async fn send_and_wait<M>(
        &self,
        message: M,
        origin: TrustedOrigin,
    ) -> Result<(), InvokeError<M::Error>>
    where
        M: Request<Reply = crate::CommandCompleted> + WireMessage,
    {
        self.invoke(message, origin).await.map(|_| ())
    }

    /// Local-first typed invocation. Remote serialization is opt-in through WireMessage.
    pub async fn invoke<M>(
        &self,
        message: M,
        origin: TrustedOrigin,
    ) -> Result<M::Reply, InvokeError<M::Error>>
    where
        M: Request + WireMessage,
        M::Reply: WireMessage,
    {
        self.invoke_with(message, origin, InvokeOptions::default())
            .await
    }

    /// Uses a whole-operation deadline, including local admission/middleware or remote I/O.
    pub async fn invoke_with<M>(
        &self,
        message: M,
        origin: TrustedOrigin,
        options: InvokeOptions,
    ) -> Result<M::Reply, InvokeError<M::Error>>
    where
        M: Request + WireMessage,
        M::Reply: WireMessage,
    {
        let context = MessageContext::new(
            origin,
            Envelope::encode(&message).map_err(BusError::from)?,
            Utc::now(),
        );
        self.invoke_context(message, context, options).await
    }

    /// Receives explicit validated metadata and a caller-controlled cancellation signal.
    /// The message must encode to the same contract/content as its supplied envelope.
    pub async fn invoke_context<M>(
        &self,
        message: M,
        context: MessageContext,
        options: InvokeOptions,
    ) -> Result<M::Reply, InvokeError<M::Error>>
    where
        M: Request + WireMessage,
        M::Reply: WireMessage,
    {
        self.invoke_target(None, message, context, options).await
    }

    /// Invokes one registered remote alias, even when a local handler or a
    /// different automatic route exists. Never falls back to another target.
    pub async fn invoke_at<M>(
        &self,
        endpoint: &EndpointAlias,
        message: M,
        origin: TrustedOrigin,
    ) -> Result<M::Reply, InvokeError<M::Error>>
    where
        M: Request + WireMessage,
        M::Reply: WireMessage,
    {
        let context = MessageContext::new(
            origin,
            Envelope::encode(&message).map_err(BusError::from)?,
            Utc::now(),
        );
        self.invoke_target(Some(endpoint), message, context, InvokeOptions::default())
            .await
    }

    /// Explicit remote invocation with caller deadlines and cancellation.
    /// Only origin, envelope, time and cancellation reach the adapter.
    pub async fn invoke_at_context<M>(
        &self,
        endpoint: &EndpointAlias,
        message: M,
        context: MessageContext,
        options: InvokeOptions,
    ) -> Result<M::Reply, InvokeError<M::Error>>
    where
        M: Request + WireMessage,
        M::Reply: WireMessage,
    {
        let remote = MessageContext::new(
            context.origin().clone(),
            context.envelope().clone(),
            context.now(),
        )
        .with_cancellation(context.cancellation().clone());
        self.invoke_target(Some(endpoint), message, remote, options)
            .await
    }

    async fn invoke_target<M>(
        &self,
        endpoint: Option<&EndpointAlias>,
        message: M,
        context: MessageContext,
        options: InvokeOptions,
    ) -> Result<M::Reply, InvokeError<M::Error>>
    where
        M: Request + WireMessage,
        M::Reply: WireMessage,
    {
        self.require_unpartitioned_execution(context.envelope())?;
        // Compare typed application content only: ingress owns metadata, not a
        // newly encoded envelope. This also validates the exact declared contract.
        let supplied = context.envelope().decode::<M>().map_err(BusError::from)?;
        if Envelope::encode(&supplied)
            .map_err(BusError::from)?
            .content_bytes()
            .map_err(BusError::from)?
            != Envelope::encode(&message)
                .map_err(BusError::from)?
                .content_bytes()
                .map_err(BusError::from)?
        {
            return Err(BusError::Invalid("message and context differ").into());
        }
        let timeout = options.timeout.unwrap_or(self.deadline::<M>()?);
        validate_timeout(timeout)?;
        validate_timeout(options.remote_timeout)?;
        let deadline = tokio::time::Instant::now() + timeout;
        let execution = async {
            if endpoint.is_none() && self.0.runtime.has_request::<M>() {
                return self
                    .invoke_local(message, context.envelope(), deadline)
                    .await;
            }
            if !options.allow_remote || !self.0.allow_remote {
                return Err(BusError::RemoteDisabled.into());
            }
            let destination = match endpoint {
                Some(alias) => alias.as_str(),
                None => match self.0.resolver.invocation(&key::<M>()?) {
                    [] => return Err(BusError::NoRoute.into()),
                    [only] => only.as_str(),
                    _ => return Err(BusError::Ambiguous.into()),
                },
            };
            let remote = self.0.remote.as_ref().ok_or(BusError::RemoteDisabled)?;
            let publisher = match self.0.endpoints.get(destination) {
                Some(Endpoint::Remote(publisher)) => publisher,
                None if endpoint.is_some() => return Err(BusError::NoRoute.into()),
                _ => return Err(BusError::RemoteDisabled.into()),
            };
            if endpoint.is_some() {
                publisher
                    .preflight_publish(destination, context.origin().tenant())
                    .map_err(BusError::from)?;
                let reply = WireMessageType::of::<M::Reply>()
                    .map_err(|_| BusError::Invalid("invalid reply contract"))?;
                remote.preflight_invocation(destination, context.envelope(), &reply)?;
            }
            let reply = tokio::time::timeout(
                options.remote_timeout,
                remote.request(destination, &context, M::Reply::NAME),
            )
            .await
            .map_err(|_| InvokeError::TimedOut)??;
            reply.require_legacy_dispatch().map_err(BusError::from)?;
            reply
                .decode::<M::Reply>()
                .map_err(|error| BusError::Wire(error).into())
        };
        tokio::select! {
            biased;
            () = context.cancellation().cancelled() => Err(InvokeError::Cancelled),
            result = tokio::time::timeout_at(deadline, execution) => result.unwrap_or(Err(InvokeError::TimedOut)),
        }
    }

    /// Enqueues routed work; no route is an error. Local buffered handlers are not awaited.
    pub async fn send<M: WireMessage>(
        &self,
        message: &M,
        origin: TrustedOrigin,
    ) -> Result<(), BusError> {
        self.0.require_messaging()?;
        let context = MessageContext::new(origin, Envelope::encode(message)?, Utc::now());
        self.dispatch_context(context, true, routed::RemoteDispatch::ConfiguredSend, None)
            .await
    }
    /// Sends with an explicit expiry. Expired work does not enter a handler.
    /// This supports buffered/inline local queues and PostgreSQL durable inboxes.
    pub async fn send_expiring<M: WireMessage>(
        &self,
        message: &M,
        origin: TrustedOrigin,
        expiration: DeliveryExpiration,
    ) -> Result<(), BusError> {
        self.send_with_delivery_options(
            message,
            origin,
            &DeliveryOptions {
                expiration: Some(expiration),
                ..Default::default()
            },
        )
        .await
    }

    /// Enqueues a routed message with explicit outgoing metadata.
    pub async fn send_with_delivery_options<M: WireMessage>(
        &self,
        message: &M,
        origin: TrustedOrigin,
        options: &DeliveryOptions,
    ) -> Result<(), BusError> {
        self.0.require_messaging()?;
        let mut context = MessageContext::new(origin, Envelope::encode(message)?, Utc::now());
        context.delivery_options = Some(Arc::new(options.clone()));
        self.dispatch_context(context, true, routed::RemoteDispatch::ConfiguredSend, None)
            .await
    }
    /// Same application routing as Send; no subscriber is a successful no-op.
    pub async fn publish<M: WireMessage>(
        &self,
        message: &M,
        origin: TrustedOrigin,
    ) -> Result<(), BusError> {
        self.0.require_messaging()?;
        let context = MessageContext::new(origin, Envelope::encode(message)?, Utc::now());
        self.dispatch_context(context, false, routed::RemoteDispatch::ConfiguredSend, None)
            .await
    }
    /// Publishes with the same explicit deadline for each subscriber.
    pub async fn publish_expiring<M: WireMessage>(
        &self,
        message: &M,
        origin: TrustedOrigin,
        expiration: DeliveryExpiration,
    ) -> Result<(), BusError> {
        self.publish_with_delivery_options(
            message,
            origin,
            &DeliveryOptions {
                expiration: Some(expiration),
                ..Default::default()
            },
        )
        .await
    }

    /// Publishes with explicit outgoing metadata; no subscriber is a no-op.
    pub async fn publish_with_delivery_options<M: WireMessage>(
        &self,
        message: &M,
        origin: TrustedOrigin,
        options: &DeliveryOptions,
    ) -> Result<(), BusError> {
        self.0.require_messaging()?;
        let mut context = MessageContext::new(origin, Envelope::encode(message)?, Utc::now());
        context.delivery_options = Some(Arc::new(options.clone()));
        self.dispatch_context(context, false, routed::RemoteDispatch::ConfiguredSend, None)
            .await
    }

    /// Sends a fresh child of this execution through normal Send routing.
    /// Inherits trusted origin, correlation and allowed application headers, not
    /// reply authority. The child has its own cancellation signal, independent of
    /// the parent. A missing route, encoding or dispatch failure returns an error.
    /// Dropping this future stops waiting but cannot undo accepted deliveries.
    pub async fn send_from<M: WireMessage>(
        &self,
        parent: &MessageContext,
        message: &M,
    ) -> Result<(), BusError> {
        self.dispatch_child(parent, message, true).await
    }

    /// Publishes a fresh child; as with Publish, no subscribers is a successful no-op.
    /// Inheritance and independent cancellation follow [`Self::send_from`].
    /// Encoding and dispatch failures return errors. Failure or cancellation can
    /// leave some subscribers with accepted deliveries; there is no rollback.
    pub async fn publish_from<M: WireMessage>(
        &self,
        parent: &MessageContext,
        message: &M,
    ) -> Result<(), BusError> {
        self.dispatch_child(parent, message, false).await
    }

    async fn dispatch_child<M: WireMessage>(
        &self,
        parent: &MessageContext,
        message: &M,
        required: bool,
    ) -> Result<(), BusError> {
        self.0.require_messaging()?;
        let child = parent.outgoing(Envelope::encode(message)?, &self.0.propagated)?;
        self.dispatch(
            MessageContext::new(parent.origin().clone(), child, Utc::now()),
            required,
        )
        .await
    }

    /// Dispatches an ingress/contextual envelope. Trusted identity remains separate.
    /// Fanout admissions are independent; failure of one destination does not undo
    /// already accepted siblings. Use returned intents for required SQL atomicity.
    pub async fn dispatch(
        &self,
        context: MessageContext,
        require_route: bool,
    ) -> Result<(), BusError> {
        self.dispatch_from(context, require_route, None).await
    }

    async fn dispatch_from(
        &self,
        context: MessageContext,
        require_route: bool,
        buffered_parent: Option<&LocalQueue>,
    ) -> Result<(), BusError> {
        self.0.require_messaging()?;
        self.dispatch_context(
            context,
            require_route,
            routed::RemoteDispatch::Refuse,
            buffered_parent,
        )
        .await
    }

    /// Resolves returned messages using the same route table as Send/Publish.
    /// Rejects in-memory routes rather than pretending they can join SQL commit.
    pub fn intent<M: WireMessage>(
        &self,
        message: &M,
        context: &MessageContext,
        required: bool,
    ) -> Result<Outgoing, BusError> {
        self.0.require_managed_durability()?;
        let envelope = context.outgoing(Envelope::encode(message)?, &self.0.propagated)?;
        let mut outgoing = self.envelope_intents(envelope.clone(), context, required)?;
        if outgoing.len() > 1 {
            return Err(crate::routing::RoutingError::MultipleEnvelopes.into());
        }
        Ok(outgoing.pop().unwrap_or(Outgoing {
            envelope,
            deliveries: Vec::new(),
        }))
    }

    pub(crate) fn deadline<M: WireMessage>(&self) -> Result<Duration, BusError> {
        Ok(self
            .0
            .timeouts
            .get(&key::<M>()?)
            .copied()
            .unwrap_or(self.0.timeout))
    }

    /// Offline inspection of the effective global/per-message execution budget.
    pub fn timeout_for<M: WireMessage>(&self) -> Result<Duration, BusError> {
        self.deadline::<M>()
    }

    /// Resolves the authenticated tenant's PostgreSQL store and runs a scoped
    /// handler there. The application selects the module; envelope headers do
    /// not select a store. A failed lookup never falls back to another tenant.
    pub async fn execute_tenant<M, H>(
        &self,
        handler: Arc<H>,
        context: MessageContext,
        registry: &raddle_postgres::tenancy::Registry,
        module: Option<&raddle::SubscriptionName>,
        flush: Arc<dyn Flush>,
    ) -> Result<Committed<H::Reply>, Failure<H::Error>>
    where
        M: WireMessage,
        H: ScopedHandler<M>,
    {
        let store = registry.resolve(context.origin().tenant(), module).await?;
        self.execute::<M, H>(handler, context, store, flush).await
    }

    /// Executes a typed scoped handler under host ownership. Dropping the caller
    /// signals cancellation; the host still drives Finally and async disposal.
    /// The result distinguishes a committed root from a later flush/callback error.
    pub async fn execute<M, H>(
        &self,
        handler: Arc<H>,
        context: MessageContext,
        store: Store,
        flush: Arc<dyn Flush>,
    ) -> Result<Committed<H::Reply>, Failure<H::Error>>
    where
        M: WireMessage,
        H: ScopedHandler<M>,
    {
        self.execute_root::<M, H>(handler, context, store, flush, false, None)
            .await
    }

    pub(crate) async fn execute_root<M, H>(
        &self,
        handler: Arc<H>,
        context: MessageContext,
        store: Store,
        flush: Arc<dyn Flush>,
        strict: bool,
        timeout: Option<Duration>,
    ) -> Result<Committed<H::Reply>, Failure<H::Error>>
    where
        M: WireMessage,
        H: ScopedHandler<M>,
    {
        self.require_unpartitioned_execution(context.envelope())
            .map_err(|_| {
                Failure::Wire(WireError::Invalid(
                    "grouped scoped execution is unsupported",
                ))
            })?;
        // Caller/host cancellation flows down, but this execution's deadline or
        // abandoned response must never cancel that shared parent or siblings.
        let execution_cancellation = context.cancellation().child();
        let context = context
            .with_cancellation(execution_cancellation)
            .with_bus(self.clone());
        let queue = self.0.execution.as_ref().ok_or(Failure::Closed)?;
        let timeout = timeout.unwrap_or(self.deadline::<M>().map_err(|_| Failure::Closed)?);
        let deadline = tokio::time::Instant::now() + timeout;
        let (sender, receiver) = oneshot::channel();
        let mut guard = CancelOnDrop(Some(context.cancellation().clone()));
        let cancellation = context.cancellation().clone();
        let job_cancellation = cancellation.clone();
        let job: BoxFuture<'static, Result<(), QueueError>> = Box::pin(async move {
            if job_cancellation.is_cancelled() {
                let _ = sender.send(Err(Failure::Cancelled));
                return Err(QueueError::Cancelled);
            }
            let result = match store.begin().await {
                Ok(scope) if strict => {
                    scoped::run_strict::<M, H>(handler, scope, context, deadline, flush, |_| ())
                        .await
                }
                Ok(scope) => {
                    scoped::run::<M, H>(handler, scope, context, deadline, flush, |_| ()).await
                }
                Err(error) => Err(Failure::Database(error)),
            };
            let outcome = match &result {
                Ok(_) => Ok(()),
                Err(Failure::Cancelled) => Err(QueueError::Cancelled),
                Err(_) => Err(QueueError::Handler),
            };
            let _ = sender.send(result);
            outcome
        });
        let submit = queue.submit_boxed(job);
        tokio::select! {
            biased;
            () = cancellation.cancelled() => return Err(Failure::Cancelled),
            _ = tokio::time::sleep_until(deadline) => return Err(Failure::TimedOut),
            result = submit => result.map_err(|_| Failure::Closed)?,
        }
        // Once admitted, let the owner report the real transaction outcome.
        // A caller timeout during commit/flush must not masquerade as rollback.
        // The pre-commit deadline still includes the time spent in this queue;
        // Finally/disposal and an in-progress SQL commit are deliberately joined.
        let result = receiver.await.map_err(|_| Failure::Closed)?;
        guard.0 = None;
        result
    }
}

fn delivery_delta(ttl: Duration) -> Result<TimeDelta, BusError> {
    TimeDelta::from_std(ttl).map_err(|_| BusError::Invalid("delivery expiration duration overflow"))
}

impl MessageBus {
    /// Typed scoped invocation through a registration also used by routed
    /// Send/Publish. Unlike ordinary Runtime invocation, returned effects run
    /// automatically in the root transaction before the successful response.
    pub async fn invoke_scoped<M, H>(
        &self,
        registration: &ScopedRegistration<M, H>,
        context: MessageContext,
    ) -> Result<Committed<H::Reply>, Failure<H::Error>>
    where
        M: WireMessage,
        H: ScopedHandler<M>,
    {
        self.execute::<M, H>(
            Arc::clone(&registration.handler),
            context,
            registration.store.clone(),
            Arc::clone(&registration.flush),
        )
        .await
    }
}

struct CancelOnDrop(Option<crate::Cancellation>);
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if let Some(cancellation) = &self.0 {
            cancellation.cancel();
        }
    }
}

fn contract_key(contract: &WireMessageType) -> Key {
    (contract.name().to_owned(), contract.version().get())
}

fn key<M: WireMessage>() -> Result<Key, BusError> {
    WireMessageType::of::<M>()
        .map(|contract| contract_key(&contract))
        .map_err(|_| BusError::Invalid("invalid contract"))
}
pub(crate) fn validate_timeout(timeout: Duration) -> Result<(), BusError> {
    if timeout < Duration::from_millis(1) || timeout > Duration::from_secs(3600) {
        return Err(BusError::Invalid("deadline outside 1ms..=1h"));
    }
    Ok(())
}
