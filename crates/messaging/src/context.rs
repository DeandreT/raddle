use std::any::Any;
use std::collections::BTreeSet;
use std::str::FromStr;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use raddle::KafkaRecordCoordinates;
use raddle::wire::{Envelope, WireError};
use tokio::sync::watch;
use uuid::Uuid;

/// A clonable cooperative cancellation signal. It carries no authorization.
#[derive(Clone, Debug)]
pub struct Cancellation {
    signal: watch::Sender<bool>,
    parent: Option<Arc<Cancellation>>,
}

impl Cancellation {
    /// Creates an uncancelled signal.
    pub fn new() -> Self {
        Self {
            signal: watch::channel(false).0,
            parent: None,
        }
    }
    /// Cancels every observer, idempotently.
    pub fn cancel(&self) {
        self.signal.send_replace(true);
    }
    /// Whether cancellation has been requested.
    pub fn is_cancelled(&self) -> bool {
        *self.signal.borrow()
            || self
                .parent
                .as_ref()
                .is_some_and(|parent| parent.is_cancelled())
    }
    /// Creates an independently cancellable execution linked to host shutdown.
    /// Cancelling/timing out this child never cancels its parent or healthy siblings.
    pub fn child(&self) -> Self {
        Self {
            signal: watch::channel(false).0,
            parent: Some(Arc::new(self.clone())),
        }
    }
    /// Waits without a lost-notification race.
    pub fn cancelled(&self) -> crate::BoxFuture<'_, ()> {
        Box::pin(async move {
            let mut receiver = self.signal.subscribe();
            let local = async {
                while !*receiver.borrow_and_update() {
                    if receiver.changed().await.is_err() {
                        return;
                    }
                }
            };
            match &self.parent {
                Some(parent) => tokio::select! { () = local => {}, () = parent.cancelled() => {} },
                None => local.await,
            }
        })
    }
}

impl Default for Cancellation {
    fn default() -> Self {
        Self::new()
    }
}

/// Identity supplied by the application's authenticated ingress, not envelope headers.
///
/// Constructing this type is an explicit trust assertion by application code. It
/// does not authenticate credentials or authorize tenant switching itself.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TrustedOrigin {
    tenant: String,
    source: String,
    username: Option<String>,
}

impl TrustedOrigin {
    /// Validates bounded, nonempty custody identities. Never call with raw headers.
    pub fn authenticated(
        tenant: impl Into<String>,
        source: impl Into<String>,
        username: Option<String>,
    ) -> Result<Self, WireError> {
        let tenant = tenant.into();
        let source = source.into();
        if [&tenant, &source]
            .iter()
            .any(|s| s.is_empty() || s.len() > 128)
            || username
                .as_ref()
                .is_some_and(|s| s.is_empty() || s.len() > 256)
        {
            return Err(WireError::Invalid("invalid authenticated origin"));
        }
        Ok(Self {
            tenant,
            source,
            username,
        })
    }
    /// Authenticated tenant; not inferred from the payload or diagnostics.
    pub fn tenant(&self) -> &str {
        &self.tenant
    }
    /// Authenticated ingress/source identity.
    pub fn source(&self) -> &str {
        &self.source
    }
    /// Optional authenticated caller name, not an authorization decision.
    pub fn username(&self) -> Option<&str> {
        self.username.as_deref()
    }
}

/// Casing used to turn trusted selectors and configured defaults into store keys.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TenantCase {
    /// Preserve the authorized spelling.
    Exact,
    /// Use Unicode lowercase without changing whitespace or other characters.
    Lowercase,
}

/// An ingress tenant policy. It never grants access or treats a wire header as
/// authority. Configure registry bindings using the resulting canonical keys.
#[derive(Clone, Debug)]
pub struct TenantPolicy {
    casing: TenantCase,
    default: Option<String>,
}

impl TenantPolicy {
    /// Configures casing and an optional, already authorized, default tenant.
    /// Without a default, an absent authenticated selector is rejected.
    pub fn new(casing: TenantCase, default: Option<&str>) -> Result<Self, WireError> {
        Ok(Self {
            casing,
            default: default.map(|id| canonical_tenant(id, casing)).transpose()?,
        })
    }

    /// Creates a context for `MessageBus::execute_tenant` using an independently
    /// authorized selector. The original wire `tenant` header is replaced with
    /// the diagnostic copy of the canonical key; it never selects the store.
    pub fn context(
        &self,
        tenant: Option<&str>,
        source: impl Into<String>,
        username: Option<String>,
        envelope: Envelope,
        now: DateTime<Utc>,
    ) -> Result<MessageContext, WireError> {
        let tenant = match tenant {
            Some(id) => canonical_tenant(id, self.casing)?,
            None => self
                .default
                .clone()
                .ok_or(WireError::Invalid("tenant is required"))?,
        };
        let origin = TrustedOrigin::authenticated(tenant.clone(), source, username)?;
        let envelope = envelope.with_header("tenant".into(), tenant)?;
        Ok(MessageContext::new(origin, envelope, now))
    }
}

fn canonical_tenant(id: &str, casing: TenantCase) -> Result<String, WireError> {
    if id.is_empty() || id.len() > 128 || id.chars().any(char::is_control) {
        return Err(WireError::Invalid("invalid tenant selector"));
    }
    let key = match casing {
        TenantCase::Exact => id.to_owned(),
        TenantCase::Lowercase => id.to_lowercase(),
    };
    if key.len() > 128 {
        return Err(WireError::Invalid("invalid tenant selector"));
    }
    Ok(key)
}

/// Header binding failure, without disclosing the value.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum HeaderError {
    /// No value was supplied.
    #[error("required message header is absent")]
    Missing,
    /// The requested explicit conversion failed.
    #[error("message header has an invalid value")]
    Invalid,
}

#[derive(Clone)]
pub(crate) struct UnknownJson(pub(crate) Arc<[u8]>);

impl std::fmt::Debug for UnknownJson {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("UnknownJson(..)")
    }
}

/// Explicit immutable execution metadata plus a cooperative cancellation signal.
/// No conversion exists from diagnostic `ExecutionContext` to authenticated origin.
#[derive(Clone, Debug)]
pub struct MessageContext {
    pub(crate) unknown_json: Option<UnknownJson>,
    pub(crate) delivery_options: Option<Arc<crate::DeliveryOptions>>,
    origin: TrustedOrigin,
    envelope: Envelope,
    kafka_coordinates: Option<KafkaRecordCoordinates>,
    now: DateTime<Utc>,
    cancellation: Cancellation,
    bus: Option<crate::MessageBus>,
    inline_reply: Option<watch::Receiver<std::sync::atomic::AtomicBool>>,
    local_data: Option<Arc<dyn Any + Send + Sync>>,
    return_data: Option<Arc<dyn Any + Send + Sync>>,
    trace_durable_attempt: bool,
    pub(crate) failure_trace: crate::AttemptFailureTrace,
}

impl MessageContext {
    /// Combines independently authenticated origin with validated untrusted metadata.
    /// `now` is explicit so the application can provide a deterministic clock.
    pub fn new(origin: TrustedOrigin, envelope: Envelope, now: DateTime<Utc>) -> Self {
        Self {
            unknown_json: None,
            delivery_options: None,
            origin,
            envelope,
            kafka_coordinates: None,
            now,
            cancellation: Cancellation::new(),
            bus: None,
            inline_reply: None,
            local_data: None,
            return_data: None,
            trace_durable_attempt: false,
            failure_trace: crate::AttemptFailureTrace::Off,
        }
    }
    /// Authenticated custody identity.
    pub fn origin(&self) -> &TrustedOrigin {
        &self.origin
    }
    /// Self-reported sender service, if present. Never use this for authentication,
    /// tenant selection or reply routing; those rely on [`Self::origin`].
    pub fn sender_service(&self) -> Option<&str> {
        self.envelope
            .headers()
            .get("raddle-sender-service")
            .map(String::as_str)
    }
    /// Original message, including untrusted application headers.
    pub fn envelope(&self) -> &Envelope {
        &self.envelope
    }
    /// Position supplied by Kafka ingress, never inferred from message headers.
    /// It is diagnostic and does not authorize a tenant or destination.
    pub fn kafka_coordinates(&self) -> Option<&KafkaRecordCoordinates> {
        self.kafka_coordinates.as_ref()
    }
    /// Time sampled by the ingress for this execution.
    pub fn now(&self) -> DateTime<Utc> {
        self.now
    }
    /// Original correlation, or this message's identity for a new conversation.
    pub fn correlation_id(&self) -> Uuid {
        self.envelope.correlation_id().unwrap_or(self.envelope.id())
    }
    /// Cancellation observed by handlers, middleware and inline effects.
    pub fn cancellation(&self) -> &Cancellation {
        &self.cancellation
    }
    /// Uses an explicitly owned caller/host cancellation signal.
    pub fn with_cancellation(mut self, cancellation: Cancellation) -> Self {
        self.cancellation = cancellation;
        self
    }
    /// Attaches process-local ingress data to this execution, replacing any
    /// prior attachment. It travels with clones of this context, never in the
    /// envelope or in a child created with [`Self::outgoing`].
    pub fn with_local_data<T: Send + Sync + 'static>(mut self, data: T) -> Self {
        self.local_data = Some(Arc::new(data));
        self
    }
    /// Gets the typed local attachment supplied by ingress, if present.
    pub fn local_data<T: Send + Sync + 'static>(&self) -> Option<&T> {
        self.local_data.as_ref()?.downcast_ref()
    }

    /// Attaches application- or adapter-supplied routing data for this dispatch
    /// and its ordinary local typed returns. It never enters the envelope.
    /// Use this for routing metadata, not delivery acknowledgments or leases.
    pub fn with_return_data<T: Send + Sync + 'static>(mut self, data: T) -> Self {
        self.return_data = Some(Arc::new(data));
        self
    }

    /// Retrieves the explicitly attached, process-local return routing data.
    pub fn return_data<T: Send + Sync + 'static>(&self) -> Option<&T> {
        self.return_data.as_ref()?.downcast_ref()
    }

    pub(crate) fn for_return(&self, envelope: Envelope) -> Self {
        let mut child = Self::new(self.origin.clone(), envelope, self.now);
        child.return_data = self.return_data.clone();
        child
    }
    /// Actual contextual application bus, when executing through a bound bus or
    /// durable endpoint. This is an explicit typed dependency, not a service locator.
    pub fn bus(&self) -> Option<&crate::MessageBus> {
        self.bus.as_ref()
    }

    /// Resolves a returned child using this execution's real application routes,
    /// authenticated origin and configured header propagation. It does not send
    /// early; return the intent so the root transaction captures it atomically.
    pub fn returned<M: raddle::wire::WireMessage>(
        &self,
        message: &M,
        required: bool,
    ) -> Result<crate::effects::Outgoing, crate::BusError> {
        self.bus
            .as_ref()
            .ok_or(crate::BusError::Invalid("contextual bus is not bound"))?
            .intent(message, self, required)
    }

    /// Returns a child to an explicitly configured remote alias, such as an
    /// alias bound to a broker topic. The child's destination is fixed before
    /// commit while the executing transaction retains ownership of the outbox.
    pub fn returned_to<M: raddle::wire::WireMessage>(
        &self,
        destination: &raddle::routing::EndpointAlias,
        message: &M,
    ) -> Result<crate::effects::Outgoing, crate::BusError> {
        self.bus
            .as_ref()
            .ok_or(crate::BusError::Invalid("contextual bus is not bound"))?
            .returned_remote_intent(destination, message, self)
    }

    /// Resolves every payload branch of returned work without sending before
    /// commit. Wrap each intent in `Effect::Outgoing` in the normal effect budget.
    pub fn returned_many<M: raddle::wire::WireMessage>(
        &self,
        message: &M,
        required: bool,
    ) -> Result<Vec<crate::effects::Outgoing>, crate::BusError> {
        self.bus
            .as_ref()
            .ok_or(crate::BusError::Invalid("contextual bus is not bound"))?
            .intents(message, self, required)
    }

    /// Resolves returned branches with explicit metadata overrides applied
    /// after propagation and configured outgoing header rules.
    pub fn returned_many_with_options<M: raddle::wire::WireMessage>(
        &self,
        message: &M,
        required: bool,
        options: &crate::DeliveryOptions,
    ) -> Result<Vec<crate::effects::Outgoing>, crate::BusError> {
        self.bus
            .as_ref()
            .ok_or(crate::BusError::Invalid("contextual bus is not bound"))?
            .intents_with_options(message, self, required, options)
    }

    /// Prepares typed children for return from a grouped PostgreSQL handler.
    /// Wrap each branch in `Effect::prepared` to stage it with the parent.
    pub fn returned_grouped<M: raddle::wire::WireMessage>(
        &self,
        message: &M,
        options: raddle::grouping::DispatchOptions,
        required: bool,
    ) -> Result<Vec<crate::effects::PreparedOutgoing>, crate::BusError> {
        self.bus
            .as_ref()
            .ok_or(crate::BusError::Invalid("contextual bus is not bound"))?
            .grouped_intents(message, self, options, required)
    }

    pub(crate) fn with_envelope(mut self, envelope: Envelope) -> Self {
        self.envelope = envelope;
        self
    }

    pub(crate) fn with_kafka_coordinates(
        mut self,
        coordinates: Option<KafkaRecordCoordinates>,
    ) -> Self {
        self.kafka_coordinates = coordinates;
        self
    }

    pub(crate) fn with_bus(mut self, bus: crate::MessageBus) -> Self {
        self.bus = Some(bus);
        self.inline_reply = None;
        self
    }
    pub(crate) fn with_inline_reply(
        mut self,
        scope: watch::Receiver<std::sync::atomic::AtomicBool>,
    ) -> Self {
        self.inline_reply = Some(scope);
        self
    }
    pub(crate) fn inline_reply(&self) -> Option<watch::Receiver<std::sync::atomic::AtomicBool>> {
        self.inline_reply.clone()
    }
    pub(crate) fn enable_durable_attempt_trace(&mut self) {
        self.trace_durable_attempt = true;
    }
    pub(crate) fn trace_durable_attempt(&self) -> bool {
        self.trace_durable_attempt
    }
    /// Binds one explicitly requested application header; never upgrades its trust.
    pub fn header<T: FromStr>(&self, name: &str) -> Result<T, HeaderError> {
        self.envelope
            .headers()
            .get(name)
            .ok_or(HeaderError::Missing)?
            .parse()
            .map_err(|_| HeaderError::Invalid)
    }
    /// Correlates a child and copies only allowlisted headers, preserving explicit overrides.
    /// Response and native RPC controls are never inherited, even with a custom allowlist.
    /// Identity fields remain separate, even if `tenant` or `authorization` is allowlisted.
    /// Returns a wire error if the resulting envelope exceeds its limits.
    pub fn outgoing(
        &self,
        mut envelope: Envelope,
        headers: &BTreeSet<String>,
    ) -> Result<Envelope, WireError> {
        for name in headers {
            if matches!(
                name.as_str(),
                "raddle-response-to"
                    | "raddle-required-response"
                    | "raddle-reply-to"
                    | "raddle-request-token"
                    | "raddle-reply-mode"
            ) {
                continue;
            }
            if !envelope.headers().contains_key(name)
                && let Some(value) = self.envelope.headers().get(name)
            {
                envelope = envelope.with_header(name.clone(), value.clone())?;
            }
        }
        envelope.correlated(self.correlation_id(), self.envelope.id())
    }
}
