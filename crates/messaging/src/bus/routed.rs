use std::collections::BTreeMap;
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::SystemTime;

use chrono::{DateTime, Utc};
use raddle::transport::{ReceiveEndpointMode, ReceiveGuard, ReceiveIdempotency, ReceiveSettlement};
use raddle::wire::{Envelope, WireMessage};
use raddle::{Event, KafkaRecordCoordinates, PublishReport};
use raddle_postgres::{Delivery, DeliveryKind};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{
    BusBuilder, BusError, BusMode, CancelOnDrop, DeliveryExpiration, DeliveryOptions, Endpoint,
    HeaderChanges, MessageBus, delivery_delta, key,
};
use crate::effects::{Outgoing, PreparedOutgoing};
use crate::routing::{
    PartitionKeyPolicy, Resolver, Route, RoutingConfig, RoutingError, RoutingExplanation,
};
use crate::{
    Cancellation, EndpointObservation, LocalQueue, MessageContext, ObservedOperation, QueueError,
    QueueMode, TrustedOrigin,
};

mod native_ack;
pub use native_ack::{AssignedNativeAck, NativeAckIngress, NativeAckProvider};

#[derive(Clone, Copy)]
pub(super) enum RemoteDispatch {
    Refuse,
    ConfiguredSend,
    ExplicitSend,
}

/// A trusted ingress bound to one registered receiving endpoint.
#[derive(Clone)]
pub struct ReceivingEndpoint {
    bus: MessageBus,
    destination: String,
    origin: TrustedOrigin,
    mode: ReceiveEndpointMode,
    admitted: ReceiveAdmission,
    guard: Arc<ReceiveGuard>,
}

/// Admission to an authenticated receiver. The transport still owns settlement.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ReceiveAdmission {
    /// A previously settled message was not dispatched again.
    Duplicate,
    /// The inline handler finished successfully.
    InlineCompleted,
    /// The volatile queue took custody; the handler may not have run yet.
    BufferedAdmitted,
    /// The durable store took custody; the in-memory option does not apply.
    DurableAdmitted,
}

impl ReceivingEndpoint {
    /// Returns the configured receiving endpoint name.
    pub fn endpoint(&self) -> &str {
        &self.destination
    }

    /// Returns the actual bound handling mode.
    pub fn mode(&self) -> ReceiveEndpointMode {
        self.mode
    }

    /// Verifies a transport binding that requires a registered inline handler
    /// for the given contract. Buffered or durable custody is not sufficient.
    pub fn require_inline_handler<M: WireMessage>(&self) -> Result<(), BusError> {
        if self.mode != ReceiveEndpointMode::Inline {
            return Err(BusError::Invalid("binding requires an inline endpoint"));
        }
        let handler = (self.destination.clone(), key::<M>()?);
        if !self.bus.0.handlers.contains_key(&handler) {
            return Err(BusError::Invalid("binding requires a registered handler"));
        }
        Ok(())
    }

    /// Admits an existing envelope through the endpoint's normal handling or
    /// custody path. Admission to a buffered or durable endpoint is not handler
    /// completion. The envelope is preserved and publication routes are bypassed.
    pub async fn dispatch(&self, envelope: Envelope) -> Result<(), BusError> {
        self.dispatch_delivery(envelope).await.map(|_| ())
    }

    /// Admit a plaintext JSON envelope using the bound origin and normal
    /// duplicate guard. Only explicitly tracked unknown policy deliveries
    /// retain these bytes. Decoded and locally constructed envelopes never do.
    pub async fn dispatch_json_bytes(&self, bytes: &[u8]) -> Result<ReceiveAdmission, BusError> {
        let envelope = Envelope::from_slice(bytes, Default::default())
            .map_err(|_| BusError::Invalid("invalid JSON envelope"))?;
        envelope.require_plaintext()?;
        let mut original = None;
        if let Some((limits, known)) = self.bus.0.unknown_json.get(&self.destination)
            && !known.contains(&(envelope.contract().to_owned(), envelope.version()))
        {
            if bytes.len() > limits.max_bytes {
                return Err(BusError::Invalid("unknown JSON exceeds tracking limit"));
            }
            envelope.validate(*limits)?;
            original = Some(crate::context::UnknownJson(Arc::from(bytes)));
        }
        self.dispatch_delivery_with(envelope, |mut context| {
            context.unknown_json = original;
            context
        })
        .await
    }

    /// Admits Kafka ingress with coordinates supplied by the native consumer.
    /// The configured endpoint and origin still determine custody.
    pub async fn dispatch_kafka(
        &self,
        envelope: Envelope,
        coordinates: KafkaRecordCoordinates,
    ) -> Result<(), BusError> {
        self.dispatch_delivery_with(envelope, |context| {
            context.with_kafka_coordinates(Some(coordinates))
        })
        .await
        .map(|_| ())
    }

    /// Dispatches a validated envelope or identifies an already settled ID.
    /// Admission does not update the guard; the transport still owns settlement.
    pub async fn dispatch_delivery(
        &self,
        envelope: Envelope,
    ) -> Result<ReceiveAdmission, BusError> {
        self.dispatch_delivery_with(envelope, std::convert::identity)
            .await
    }

    pub(super) async fn dispatch_delivery_with(
        &self,
        envelope: Envelope,
        attach: impl FnOnce(MessageContext) -> MessageContext,
    ) -> Result<ReceiveAdmission, BusError> {
        self.bus.require_non_actor(&envelope)?;
        envelope.require_legacy_dispatch()?;
        self.bus
            .require_durable_for_rate_limited_ingress(&self.destination, envelope.contract())?;
        if self.guard.contains(envelope.id()) {
            return Ok(ReceiveAdmission::Duplicate);
        }
        let context = attach(
            MessageContext::new(self.origin.clone(), envelope, Utc::now())
                .with_bus(self.bus.clone()),
        );
        self.bus
            .admit(&self.destination, context, None, None, &[], None)
            .await?;
        Ok(self.admitted)
    }

    /// Reports the original delivery's native settlement. Retry, uncertain
    /// and durable outcomes leave the guard unchanged.
    pub fn settled(&self, id: Uuid, settlement: ReceiveSettlement) {
        self.guard.settled(id, settlement);
    }
}

/// An application-owned binding to one inline endpoint and a trusted origin.
pub struct InlineIngress {
    endpoint: ReceivingEndpoint,
}

impl InlineIngress {
    /// Runs the registered handler through the inline endpoint.
    ///
    /// Cancellation stops admission or drops in-flight execution without
    /// undoing effects already performed. Dropping the dispatch future also
    /// signals the handler context.
    pub async fn dispatch(
        &self,
        envelope: Envelope,
        cancellation: &Cancellation,
    ) -> Result<(), BusError> {
        envelope.require_legacy_dispatch()?;
        let ReceivingEndpoint {
            bus,
            destination,
            origin,
            ..
        } = &self.endpoint;
        let context = MessageContext::new(origin.clone(), envelope, Utc::now())
            .with_cancellation(cancellation.child())
            .with_bus(bus.clone());
        let mut guard = CancelOnDrop(Some(context.cancellation().clone()));
        let result = tokio::select! {
            biased;
            () = cancellation.cancelled() => Err(QueueError::Cancelled.into()),
            result = bus.admit_dispatch(destination, context, None, None, &[], None) => result,
        };
        guard.0 = None;
        result
    }
}

impl BusBuilder {
    /// Freezes declared layered publication plans and explanations. No I/O or
    /// tasks start here. Legacy route/handler registrations remain explicit pins;
    /// Invoke retains exactly the legacy route view, not publication projections.
    pub fn build_routed(mut self, config: RoutingConfig) -> Result<MessageBus, BusError> {
        let resolver = self.routing_preview(&config)?;
        self.validate_routing(&resolver)?;
        self.partition_key_policy = config.grouping.partition_key;
        self.resolver = resolver;
        self.freeze_endpoint_policies();
        Ok(MessageBus::from_builder(self))
    }
    pub(crate) fn routing_preview(&self, config: &RoutingConfig) -> Result<Resolver, BusError> {
        if config.grouping.partition_key == PartitionKeyPolicy::ParentGroup
            && self.grouped_durable.is_empty()
        {
            return Err(RoutingError::Invalid(
                "group-to-key propagation requires prepared returned custody",
            )
            .into());
        }
        // Actual ownership tightens grouping validation without rewriting the
        // declaration metadata observed by existing routing-source callbacks.
        let handled = self
            .handlers
            .keys()
            .map(|(_, key)| key.clone())
            .chain(self.selected_durable.values().cloned())
            .chain(
                self.grouped_durable
                    .values()
                    .flat_map(|(_, keys)| keys.iter().cloned()),
            )
            .collect();
        for target in config.locals.values().flatten() {
            if matches!(self.endpoints.get(target), Some(Endpoint::Remote(_))) {
                return Err(RoutingError::Invalid(
                    "conventional local binding needs a receiving endpoint",
                )
                .into());
            }
        }
        Ok(Resolver::compile(
            config,
            &self.routes,
            &self.endpoints.keys().cloned().collect(),
            &handled,
        )?)
    }
    pub(crate) fn validate_routing(&self, resolver: &Resolver) -> Result<(), BusError> {
        for (key, targets) in &resolver.targets {
            for target in targets {
                if resolver.grouping_active(key)
                    && !self.is_partitioned(target)
                    && !self.grouped_remotes.contains(target)
                {
                    return Err(BusError::Invalid(
                        "native grouping requires a partitioned receiver or grouped publisher",
                    ));
                }
                if let Some((_, contracts)) = self.grouped_durable.get(target)
                    && !contracts.contains(key)
                {
                    return Err(BusError::Invalid(
                        "grouped durable target has no matching receiver",
                    ));
                }
                if matches!(self.endpoints.get(target), Some(Endpoint::Local(_)))
                    && !self.handlers.contains_key(&(target.clone(), key.clone()))
                {
                    return Err(
                        RoutingError::Invalid("receiving target has no concrete handler").into(),
                    );
                }
                if let Some(allowed) = self.routed_receivers.get(key)
                    && !matches!(self.endpoints.get(target), Some(Endpoint::Remote(_)))
                    && !allowed.contains(target)
                {
                    return Err(RoutingError::Invalid("late unbound receiving target").into());
                }
            }
        }
        Ok(())
    }

    fn is_partitioned(&self, target: &str) -> bool {
        self.grouped_durable.contains_key(target)
            || matches!(self.endpoints.get(target), Some(Endpoint::Local(queue)) if queue.is_partitioned())
    }
}

impl MessageBus {
    pub(super) fn require_unpartitioned_execution(
        &self,
        envelope: &Envelope,
    ) -> Result<(), BusError> {
        envelope.require_legacy_dispatch()?;
        let key = (envelope.contract().to_owned(), envelope.version());
        let partitioned_handler = self.0.handlers.keys().any(|(endpoint, handled)| {
            handled == &key
                && matches!(&self.0.endpoints[endpoint], Endpoint::Local(queue) if queue.is_partitioned())
        });
        self.require_non_actor(envelope)?;
        if partitioned_handler
            || self.0.resolver.grouping_active(&key)
            || self
                .0
                .resolver
                .routes(&key)
                .iter()
                .any(|route| self.0.is_partitioned(&route.destination))
        {
            return Err(BusError::Invalid(
                "grouped contracts require buffered Send/Publish execution",
            ));
        }
        Ok(())
    }
    /// Sends with explicit logical group/transport-key overrides. Dispatch
    /// requires enrolled buffered/PostgreSQL receivers or exact remote support.
    pub async fn send_with_options<M: WireMessage>(
        &self,
        message: &M,
        origin: TrustedOrigin,
        options: raddle::grouping::DispatchOptions,
    ) -> Result<(), BusError> {
        self.0.require_messaging()?;
        self.dispatch_context(
            MessageContext::new(
                origin,
                with_options(Envelope::encode(message)?, options)?,
                Utc::now(),
            ),
            true,
            RemoteDispatch::ExplicitSend,
            None,
        )
        .await
    }
    /// Publishes through the same compiled resolver with explicit overrides.
    pub async fn publish_with_options<M: WireMessage>(
        &self,
        message: &M,
        origin: TrustedOrigin,
        options: raddle::grouping::DispatchOptions,
    ) -> Result<(), BusError> {
        self.0.require_messaging()?;
        self.dispatch_context(
            MessageContext::new(
                origin,
                with_options(Envelope::encode(message)?, options)?,
                Utc::now(),
            ),
            false,
            RemoteDispatch::ExplicitSend,
            None,
        )
        .await
    }
    /// Binds a caller to one configured inline endpoint before reading messages.
    ///
    /// Envelope metadata and publication routes cannot select the bound endpoint
    /// or trusted origin.
    pub fn bind_inline_ingress(
        &self,
        destination: &str,
        origin: TrustedOrigin,
    ) -> Result<InlineIngress, BusError> {
        if !matches!(self.0.endpoints.get(destination), Some(Endpoint::Local(queue)) if queue.mode() == QueueMode::Inline)
        {
            return Err(BusError::Invalid(
                "ingress binding requires an inline endpoint",
            ));
        }
        Ok(InlineIngress {
            endpoint: self.receiving_endpoint(destination, origin)?,
        })
    }

    /// Binds an authenticated transport to an existing local, policy or durable
    /// endpoint. A remote publication endpoint is never an ingress destination.
    pub fn receiving_endpoint(
        &self,
        destination: &str,
        origin: TrustedOrigin,
    ) -> Result<ReceivingEndpoint, BusError> {
        self.receiving_endpoint_with_idempotency(destination, origin, None)
    }

    /// Binds one authenticated receiver and resolves its optional process-local
    /// guard from the actual endpoint. Keep the binding across reconnects.
    /// Durable custody is unchanged and warns if given an in-memory option.
    pub fn receiving_endpoint_with_idempotency(
        &self,
        destination: &str,
        origin: TrustedOrigin,
        settings: Option<ReceiveIdempotency>,
    ) -> Result<ReceivingEndpoint, BusError> {
        self.0.require_messaging()?;
        if self.0.is_partitioned(destination) {
            return Err(BusError::Invalid(
                "grouped ingress requires a resolved publication route",
            ));
        }
        let (mode, admitted) = match self.0.endpoints.get(destination) {
            Some(Endpoint::Local(queue)) if queue.mode() == QueueMode::Inline => (
                ReceiveEndpointMode::Inline,
                ReceiveAdmission::InlineCompleted,
            ),
            Some(Endpoint::Local(_) | Endpoint::Policy(_)) => (
                ReceiveEndpointMode::Buffered,
                ReceiveAdmission::BufferedAdmitted,
            ),
            Some(Endpoint::Durable(_)) => (
                ReceiveEndpointMode::Durable,
                ReceiveAdmission::DurableAdmitted,
            ),
            _ => return Err(BusError::Invalid("not a receiving endpoint")),
        };
        let guard = ReceiveGuard::new(destination, mode, settings)?;
        Ok(ReceivingEndpoint {
            bus: self.clone(),
            destination: destination.to_owned(),
            origin,
            mode,
            admitted,
            guard: Arc::new(guard),
        })
    }

    pub(crate) async fn dispatch_received(
        &self,
        context: MessageContext,
        require_route: bool,
    ) -> Result<(), BusError> {
        let key = (
            context.envelope().contract().to_owned(),
            context.envelope().version(),
        );
        let routes = self.0.resolver.routes(&key);
        for route in routes {
            self.require_durable_for_rate_limited_ingress(
                &route.destination,
                route.output_contract(),
            )?;
        }
        self.dispatch(context, require_route).await
    }

    fn require_durable_for_rate_limited_ingress(
        &self,
        endpoint: &str,
        contract: &str,
    ) -> Result<(), BusError> {
        if let Endpoint::Policy(queue) = &self.0.endpoints[endpoint]
            && queue.limits(contract)
        {
            return Err(BusError::Invalid(
                "rate-limited external listener requires a durable inbox",
            ));
        }
        Ok(())
    }

    /// Broadcasts to receivers on this node without using remote routes.
    /// Configured local routes keep their usual custody and dispatch policy.
    /// Plain serverless and buses without local routes invoke typed subscribers.
    /// Mediator-only buses refuse broadcasts.
    pub async fn broadcast_local<M: Event + WireMessage>(
        &self,
        message: M,
        origin: TrustedOrigin,
    ) -> Result<LocalBroadcast<M::Error>, BusError> {
        self.0.require_messaging()?;
        self.broadcast_local_using(message, |message| {
            Ok(MessageContext::new(
                origin,
                Envelope::encode(message)?,
                Utc::now(),
            ))
        })
        .await
    }

    /// Broadcasts a prepared event on this node. Configured local routes
    /// receive its existing envelope and trusted origin under their normal
    /// admission policies. Without local routes, typed subscribers run inline.
    pub async fn broadcast_local_context<M: Event + WireMessage>(
        &self,
        context: MessageContext,
    ) -> Result<LocalBroadcast<M::Error>, BusError> {
        self.0.require_messaging()?;
        let message = context.envelope().decode::<M>()?;
        self.broadcast_local_using(message, |_| Ok(context)).await
    }

    async fn broadcast_local_using<M: Event + WireMessage>(
        &self,
        message: M,
        prepare: impl FnOnce(&M) -> Result<MessageContext, BusError>,
    ) -> Result<LocalBroadcast<M::Error>, BusError> {
        let key = key::<M>()?;
        if self.0.actors.contains_key(&key) {
            return Err(BusError::Invalid("actor messages require their mailbox"));
        }
        if !matches!(self.0.mode, BusMode::Serverless) {
            let local: Vec<_> = self
                .0
                .resolver
                .routes(&key)
                .iter()
                .filter(|route| {
                    !matches!(self.0.endpoints[&route.destination], Endpoint::Remote(_))
                })
                .cloned()
                .collect();
            if !local.is_empty() {
                self.0.resolver.check_grouping(&key)?;
                self.dispatch_routes(
                    prepare(&message)?,
                    &local,
                    true,
                    RemoteDispatch::Refuse,
                    None,
                )
                .await?;
                return Ok(LocalBroadcast::Admitted);
            }
        }
        Ok(LocalBroadcast::Invoked(
            self.0.runtime.publish(message).await,
        ))
    }

    /// Frozen publication plan and exact legacy invocation view. This executes
    /// neither discovery nor conversion callbacks and promises no handler success.
    pub fn explain<M: WireMessage>(&self) -> Result<RoutingExplanation, BusError> {
        Ok(self.0.resolver.explain(&key::<M>()?))
    }

    /// Finds a registered plan by its full contract and version. An unknown
    /// key is distinct from a registered contract with no destinations.
    /// No short-name, case normalization, or version fallback is performed.
    pub fn explain_contract(&self, contract: &str, version: u32) -> Option<&RoutingExplanation> {
        raddle::SubscriptionName::try_new(contract).ok()?;
        self.0
            .resolver
            .explain_registered(&(contract.to_owned(), version))
    }

    /// All frozen plans in contract/version order, including publish-only
    /// declarations. Reading or serializing these plans does not call route
    /// sources, materialize handlers, or access stores and transports.
    pub fn routing_plans(&self) -> impl Iterator<Item = &RoutingExplanation> {
        self.0.resolver.explanations()
    }
    /// Explicit configured destination, bypassing publication selectors and
    /// projections. Confirmation means this endpoint's normal custody guarantee.
    pub async fn send_to<M: WireMessage>(
        &self,
        endpoint: &str,
        message: &M,
        origin: TrustedOrigin,
    ) -> Result<(), BusError> {
        self.send_to_with_options(endpoint, message, origin, Default::default())
            .await
    }

    /// Sends to one configured direct remote publisher with native message
    /// expiry. Already-expired messages are skipped. This does not set local
    /// delivery defaults or a destination queue TTL.
    pub async fn send_to_expiring<M: WireMessage>(
        &self,
        endpoint: &str,
        message: &M,
        expires_at: SystemTime,
    ) -> Result<(), BusError> {
        self.0.require_messaging()?;
        if self.0.grouped_remotes.contains(endpoint) {
            return Err(BusError::Invalid(
                "direct expiration lacks trusted grouping context",
            ));
        }
        if matches!(self.0.mode, BusMode::ServerlessWithOutbox { .. }) {
            return Err(BusError::Invalid(
                "direct expiration is unsupported by the serverless outbox",
            ));
        }
        let Some(Endpoint::Remote(transport)) = self.0.endpoints.get(endpoint) else {
            return Err(BusError::Invalid(
                "delivery expiration requires a configured remote sender",
            ));
        };
        let envelope = Envelope::encode(message)?;
        self.require_non_actor(&envelope)?;
        self.with_endpoint_deadline(
            endpoint,
            transport.publish_expiring(endpoint, &envelope, expires_at),
        )
        .await
    }

    /// Explicit destination with native dispatch overrides, subject to admission checks.
    pub async fn send_to_with_options<M: WireMessage>(
        &self,
        endpoint: &str,
        message: &M,
        origin: TrustedOrigin,
        options: raddle::grouping::DispatchOptions,
    ) -> Result<(), BusError> {
        self.0.require_messaging()?;
        if !self.0.endpoints.contains_key(endpoint) {
            return Err(BusError::Invalid("unknown endpoint"));
        }
        let context = MessageContext::new(
            origin,
            with_options(Envelope::encode(message)?, options)?,
            Utc::now(),
        );
        let route = Route::direct(endpoint.into(), key::<M>()?, "direct");
        self.dispatch_routes(context, &[route], true, RemoteDispatch::ExplicitSend, None)
            .await
    }

    pub(super) async fn dispatch_context(
        &self,
        context: MessageContext,
        required: bool,
        remote_dispatch: RemoteDispatch,
        buffered_parent: Option<&LocalQueue>,
    ) -> Result<(), BusError> {
        let envelope = context.envelope();
        let key = (envelope.contract().to_owned(), envelope.version());
        if let Some(actor) = self.0.actors.get(&key) {
            return actor.admit(&context).await;
        }
        self.0.resolver.check_grouping(&key)?;
        self.dispatch_routes(
            context,
            self.0.resolver.routes(&key),
            required,
            remote_dispatch,
            buffered_parent,
        )
        .await
    }

    async fn dispatch_routes(
        &self,
        context: MessageContext,
        routes: &[Route],
        required: bool,
        remote_dispatch: RemoteDispatch,
        buffered_parent: Option<&LocalQueue>,
    ) -> Result<(), BusError> {
        self.require_non_actor(context.envelope())?;
        if required && routes.is_empty() {
            return Err(BusError::NoRoute);
        }
        if routes.len() > 1
            && context
                .envelope()
                .headers()
                .contains_key(super::response::RESPONSE_TO)
        {
            return Err(BusError::Ambiguous);
        }
        if context
            .envelope()
            .headers()
            .contains_key(super::response::REQUIRED_RESPONSE)
        {
            let [route] = routes else {
                return Err(BusError::Ambiguous);
            };
            if !route.path.is_empty()
                || !matches!(self.0.endpoints.get(&route.destination), Some(Endpoint::Local(queue)) if queue.mode() == QueueMode::Inline)
            {
                return Err(BusError::Invalid(
                    "a required response needs one direct inline handler",
                ));
            }
        }
        if let BusMode::ServerlessWithOutbox { store, policy } = &self.0.mode {
            return self
                .dispatch_serverless(&context, routes, store, *policy)
                .await;
        }
        // Plain serverless drops local targets before resolving grouped custody
        // or consulting a PostgreSQL receipt store.
        let remote_routes;
        let routes = if matches!(self.0.mode, BusMode::Serverless) {
            remote_routes = routes
                .iter()
                .filter(|route| matches!(self.0.endpoints[&route.destination], Endpoint::Remote(_)))
                .cloned()
                .collect::<Vec<_>>();
            if required && remote_routes.is_empty() {
                return Err(BusError::ServerlessDurabilityDisabled);
            }
            remote_routes.as_slice()
        } else {
            routes
        };
        self.preflight_routes(routes, context.origin().tenant())?;
        let context = context.with_bus(self.clone());
        let mut authority: Option<&raddle_postgres::Store> = None;
        for route in routes {
            if self.0.grouped_durable.contains_key(&route.destination)
                && let Endpoint::Durable(store) = &self.0.endpoints[&route.destination]
            {
                if authority.is_some_and(|first| !first.shares_pool(store)) {
                    return Err(BusError::Invalid(
                        "a grouped publication must share one PostgreSQL receipt store",
                    ));
                }
                authority = Some(store);
            }
        }
        let route_plan = if authority.is_some() {
            Some(route_plan(routes)?)
        } else {
            None
        };
        let mut prepared = BTreeMap::new();
        let mut admissions = Vec::new();
        // Resolve and capability-check every branch before admitting any. A later
        // unsupported profile must not leave an earlier buffer acknowledging it.
        let mut grouped_paths = BTreeMap::new();
        for route in routes {
            let grouped = self.0.is_partitioned(&route.destination)
                || self.0.grouped_remotes.contains(&route.destination);
            *grouped_paths.entry(route.path_key()).or_insert(false) |= grouped;
        }
        let mut failure = None;
        let mut skip = Vec::with_capacity(routes.len());
        for route in routes {
            let path = route.path_key();
            let mut skip_branch = false;
            if self.0.grouped_durable.contains_key(&route.destination)
                && let Endpoint::Durable(store) = &self.0.endpoints[&route.destination]
            {
                skip_branch = store
                    .grouped_receipt(
                        context.origin().source(),
                        context.origin().tenant(),
                        context.envelope(),
                        &route.destination,
                        &path,
                        route_plan
                            .as_ref()
                            .ok_or(BusError::Invalid("grouped route plan missing"))?,
                    )
                    .await?
                    .is_some();
                if skip_branch {
                    let (grouping, _) = &self.0.grouped_durable[&route.destination];
                    store
                        .validate_grouping(&route.destination, grouping)
                        .await?;
                }
            }
            skip.push((path, skip_branch));
        }
        let defaults = DeliveryOptions::default();
        let options = context.delivery_options.as_deref().unwrap_or(&defaults);
        for (route, (path, skip_branch)) in routes.iter().zip(skip) {
            if skip_branch {
                continue;
            }
            let grouped = grouped_paths[&path];
            let envelope = prepared
                .entry(path.clone())
                .or_insert_with(|| {
                    let envelope =
                        route.prepare(context.envelope(), context.origin(), &self.0.propagated)?;
                    let resolved =
                        self.0
                            .resolver
                            .prepare_group(&envelope, context.origin(), grouped)?;
                    match remote_dispatch {
                        RemoteDispatch::Refuse => Ok(resolved),
                        RemoteDispatch::ConfiguredSend | RemoteDispatch::ExplicitSend => {
                            self.0.partition_key_policy.promote(resolved, None)
                        }
                    }
                })
                .clone()
                .map_err(BusError::Routing)
                .and_then(|envelope| {
                    self.outgoing_headers(&route.destination, envelope, &options.headers)
                });
            // Finalize each remote branch once, before any sibling takes custody.
            let envelope = match (
                envelope,
                &self.0.sender_service,
                &self.0.endpoints[&route.destination],
            ) {
                (Ok(envelope), Some(name), Endpoint::Remote(transport))
                    if !transport.discards() =>
                {
                    let grouped = envelope.dispatch().is_some();
                    match envelope.with_header("raddle-sender-service".into(), name.clone()) {
                        Err(error) if grouped => return Err(error.into()),
                        // Ordinary fanout reports this branch's error after trying siblings.
                        result => result.map_err(BusError::Wire),
                    }
                }
                (other, _, _) => other,
            };
            let envelope = match envelope {
                Err(error) if self.0.grouped_remotes.contains(&route.destination) => {
                    return Err(error);
                }
                other => other,
            };
            if let Ok(envelope) = &envelope {
                self.check_dispatch_destination(&route.destination, envelope, remote_dispatch)?;
            }
            admissions.push((route, path, envelope));
        }
        // A concurrent first admission can install a conflicting plan after
        // preflight. Let grouped custody recheck under its tenant lock before
        // any independent non-grouped sibling can accept the root.
        admissions
            .sort_by_key(|(route, _, _)| !self.0.grouped_durable.contains_key(&route.destination));
        for (route, path, envelope) in admissions {
            let result = match envelope {
                Ok(envelope) => {
                    self.admit(
                        &route.destination,
                        context.clone().with_envelope(envelope),
                        buffered_parent,
                        Some(context.envelope()),
                        &path,
                        route_plan.as_ref(),
                    )
                    .await
                }
                Err(error) => Err(error),
            };
            if let Err(error) = result {
                if matches!(
                    error,
                    BusError::Storage(raddle_postgres::Error::IdentityConflict)
                ) && self.0.grouped_durable.contains_key(&route.destination)
                {
                    return Err(error);
                }
                failure.get_or_insert(error);
            }
        }
        failure.map_or(Ok(()), Err)
    }

    fn outgoing_headers(
        &self,
        destination: &str,
        mut envelope: Envelope,
        overrides: &HeaderChanges,
    ) -> Result<Envelope, BusError> {
        let key = (envelope.contract().to_owned(), envelope.version());
        let subscriber = self
            .0
            .subscriber_header_rules
            .get(destination)
            .into_iter()
            .flatten();
        let message = self.0.message_header_rules.get(&key).into_iter().flatten();
        for rule in subscriber.chain(message) {
            let changes = catch_unwind(AssertUnwindSafe(|| rule(&envelope)))
                .map_err(|_| BusError::Invalid("outgoing header rule panicked"))??;
            envelope = apply_header_changes(envelope, &changes)?;
        }
        apply_header_changes(envelope, overrides)
    }
    fn expires_at(
        &self,
        destination: &str,
        key: &super::Key,
        created: DateTime<Utc>,
        expiration: Option<DeliveryExpiration>,
    ) -> Result<Option<DateTime<Utc>>, BusError> {
        let ttl = match expiration {
            Some(DeliveryExpiration::At(at)) => return Ok(Some(at)),
            Some(DeliveryExpiration::Within(ttl)) => Some(delivery_delta(ttl)?),
            None => self
                .0
                .message_expirations
                .get(key)
                .or_else(|| self.0.subscriber_expirations.get(destination))
                .copied(),
        };
        ttl.map(|ttl| {
            created
                .checked_add_signed(ttl)
                .ok_or(BusError::Invalid("delivery expiration date overflow"))
        })
        .transpose()
    }

    fn preflight_routes(&self, routes: &[Route], tenant: &str) -> Result<(), BusError> {
        // Check authority for the full plan before any sibling accepts custody.
        for route in routes {
            if let Endpoint::Remote(transport) = &self.0.endpoints[&route.destination] {
                transport.preflight_publish(&route.destination, tenant)?;
            }
        }
        Ok(())
    }

    fn check_dispatch_destination(
        &self,
        destination: &str,
        envelope: &Envelope,
        remote_dispatch: RemoteDispatch,
    ) -> Result<(), BusError> {
        if envelope.dispatch().is_none() || self.0.is_partitioned(destination) {
            return Ok(());
        }
        let unsupported = BusError::Invalid("native dispatch unsupported by destination");
        if let Endpoint::Remote(transport) = &self.0.endpoints[destination]
            && (matches!(remote_dispatch, RemoteDispatch::ExplicitSend)
                || matches!(remote_dispatch, RemoteDispatch::ConfiguredSend)
                    && self.0.grouped_remotes.contains(destination))
        {
            transport
                .preflight_dispatch(destination, envelope)
                .map_err(|_| unsupported)
        } else {
            Err(unsupported)
        }
    }
    pub(super) async fn admit(
        &self,
        destination: &str,
        context: MessageContext,
        buffered_parent: Option<&LocalQueue>,
        original: Option<&Envelope>,
        path: &[(String, u32)],
        route_plan: Option<&[u8; 32]>,
    ) -> Result<(), BusError> {
        self.admit_dispatch(
            destination,
            context.with_cancellation(Cancellation::new()),
            buffered_parent,
            original,
            path,
            route_plan,
        )
        .await
    }

    async fn admit_dispatch(
        &self,
        destination: &str,
        context: MessageContext,
        buffered_parent: Option<&LocalQueue>,
        original: Option<&Envelope>,
        path: &[(String, u32)],
        route_plan: Option<&[u8; 32]>,
    ) -> Result<(), BusError> {
        let admission = self.dispatch_endpoint(
            destination,
            context,
            buffered_parent,
            original,
            path,
            route_plan,
            None,
        );
        self.with_endpoint_deadline(destination, admission).await
    }

    pub(super) async fn with_endpoint_deadline(
        &self,
        destination: &str,
        admission: impl Future<Output = Result<(), BusError>>,
    ) -> Result<(), BusError> {
        if let Some(deadline) = self.0.endpoint_configuration[destination].deadline {
            tokio::time::timeout(deadline.0, admission)
                .await
                .map_err(|_| BusError::EndpointTimedOut)?
        } else {
            admission.await
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn dispatch_endpoint(
        &self,
        destination: &str,
        mut context: MessageContext,
        buffered_parent: Option<&LocalQueue>,
        original: Option<&Envelope>,
        path: &[(String, u32)],
        route_plan: Option<&[u8; 32]>,
        native_slot: Option<&raddle_postgres::cluster::NativeSlotGrant>,
    ) -> Result<(), BusError> {
        self.require_non_actor(context.envelope())?;
        let key = (
            context.envelope().contract().to_owned(),
            context.envelope().version(),
        );
        let expires_at = self.expires_at(
            destination,
            &key,
            context.envelope().created_at(),
            context
                .delivery_options
                .take()
                .and_then(|options| options.expiration),
        )?;
        if expires_at.is_some_and(|at| at <= Utc::now()) {
            if native_slot.is_some() {
                return Err(BusError::Invalid("expired native delivery"));
            }
            return Ok(());
        }
        if expires_at.is_some()
            && matches!(
                &self.0.endpoints[destination],
                Endpoint::Remote(_) | Endpoint::Policy(_)
            )
        {
            return Err(BusError::Invalid(
                "destination does not support delivery expiration",
            ));
        }
        match &self.0.endpoints[destination] {
            Endpoint::Policy(queue) => queue.submit(context).await?,
            Endpoint::Local(queue) => {
                let Some(handler) = self.0.handlers.get(&(destination.into(), key.clone())) else {
                    self.1.no_handler(destination, &context);
                    return Err(BusError::Invalid("local route has no handler"));
                };
                let pending = handler
                    .trackable
                    .then(|| self.1.dispatched(destination, &context))
                    .flatten();
                let execute = Arc::clone(&handler.execute);
                let timeout = self
                    .0
                    .endpoint_timeouts
                    .get(&(destination.into(), key.clone()))
                    .copied()
                    .or_else(|| self.0.timeouts.get(&key).copied())
                    .unwrap_or(self.0.timeout);
                if queue.is_partitioned() {
                    let envelope = context.envelope().clone();
                    let tenant = context.origin().tenant().to_owned();
                    let exempt = self.0.resolver.exempt(&envelope);
                    queue
                        .submit_envelope(&envelope, &tenant, exempt, async move {
                            if expires_at.is_some_and(|at| at <= Utc::now()) {
                                return Ok(());
                            }
                            let outcome = execute(
                                context,
                                tokio::time::Instant::now() + timeout,
                                expires_at,
                                pending,
                            )
                            .await?;
                            if let Some(pending) = outcome.pending {
                                pending.finished(true);
                            }
                            Ok(())
                        })
                        .await?;
                    return Ok(());
                }
                let deadline = tokio::time::Instant::now() + timeout;
                if queue.mode() == QueueMode::Buffered {
                    let bus = self.clone();
                    let worker = queue.clone();
                    let job = async move {
                        if expires_at.is_some_and(|at| at <= Utc::now()) {
                            return Ok(());
                        }
                        let outcome =
                            execute(context.clone(), deadline, expires_at, pending).await?;
                        let result = context
                            .complete_returns(&bus, outcome.returned, None, deadline, Some(&worker))
                            .await
                            .map_err(|error| match error {
                                BusError::Queue(error) => error,
                                _ => QueueError::Handler,
                            });
                        // The parent remains pending while its returned children enter the queue.
                        if let Some(pending) = outcome.pending {
                            pending.finished(result.is_ok());
                        }
                        result
                    };
                    if buffered_parent.is_some_and(|parent| parent.shares_buffer(queue)) {
                        queue.try_submit_continuation(job)?;
                    } else {
                        queue.submit(job).await?;
                    }
                    return Ok(());
                }
                let required = context.required_response(self)?;
                let Some(outcome) = queue
                    .submit_inline(async {
                        // A local admission permit can arrive long after receive.
                        if let Some(grant) = native_slot {
                            // Keep the PostgreSQL transaction future out of every
                            // nested dispatch, including ordinary sends without a grant.
                            Box::pin(grant.check())
                                .await
                                .map_err(|_| QueueError::Cancelled)?;
                        }
                        if expires_at.is_some_and(|at| at <= Utc::now()) {
                            if native_slot.is_some() {
                                return Err(QueueError::Cancelled);
                            }
                            return Ok(None);
                        }
                        // Retained contexts cannot keep the handler's reply permission alive.
                        let mut execution = context.clone();
                        let scope = context
                            .envelope()
                            .headers()
                            .contains_key(super::response::RESPONSE_TO)
                            .then(|| tokio::sync::watch::channel(AtomicBool::new(false)));
                        if let Some((_, permission)) = &scope {
                            execution = execution.with_inline_reply(permission.clone());
                        }
                        execute(execution, deadline, expires_at, pending)
                            .await
                            .map(Some)
                    })
                    .await?
                else {
                    return Ok(());
                };
                // The inline permit is released before admitting any child.
                let result = context
                    .complete_returns(self, outcome.returned, required, deadline, buffered_parent)
                    .await;
                if let Some(pending) = outcome.pending {
                    pending.finished(result.is_ok());
                }
                result?;
            }
            Endpoint::Durable(store) => {
                let mut delivery = Delivery::new(DeliveryKind::Local, destination, Utc::now());
                delivery.expires_at = expires_at;
                if let Some((grouping, contracts)) = self.0.grouped_durable.get(destination) {
                    let original =
                        original.ok_or(BusError::Invalid("grouped route root missing"))?;
                    if !contracts.contains(&key) {
                        return Err(BusError::Invalid(
                            "grouped durable target has no matching receiver",
                        ));
                    }
                    let envelope = context.envelope();
                    let prepared = grouping.prepare(
                        context.origin().tenant(),
                        envelope,
                        &delivery,
                        self.0.resolver.exempt(envelope),
                    )?;
                    let mut scope = store.begin().await?;
                    scope
                        .stage_grouped_branch(
                            context.origin().source(),
                            original,
                            path,
                            route_plan,
                            prepared,
                        )
                        .await?;
                    scope.commit(Utc::now()).await?;
                    return Ok(());
                }
                let mut scope = store.begin().await?;
                let origin = context.origin();
                let deliveries = [delivery];
                if let Some(original) = &context.unknown_json {
                    scope
                        .stage_unknown_json(
                            origin.source(),
                            origin.tenant(),
                            &original.0,
                            &deliveries[0],
                        )
                        .await?;
                } else if let Some(coordinates) = context.kafka_coordinates() {
                    scope
                        .stage_received_kafka(
                            origin.source(),
                            origin.tenant(),
                            context.envelope(),
                            &deliveries,
                            coordinates,
                        )
                        .await?;
                } else {
                    scope
                        .stage_received(
                            origin.source(),
                            origin.tenant(),
                            context.envelope(),
                            &deliveries,
                        )
                        .await?;
                }
                scope.commit(Utc::now()).await?;
            }
            Endpoint::Remote(transport) => {
                if transport.discards() {
                    if let Some(record) = self.1.observe_tracked_publication(
                        destination,
                        &context,
                        crate::tracking::ActivityKind::Discarded,
                    ) {
                        record();
                    }
                    return Ok(());
                }
                let envelope = context.envelope();
                let acknowledgement = self.1.observe_tracked_publication(
                    destination,
                    &context,
                    crate::tracking::ActivityKind::Acknowledged,
                );
                let result = transport
                    .publish(destination, Some(context.origin().tenant()), envelope)
                    .await;
                self.observe_publication(destination, envelope, result.is_ok());
                result?;
                if let Some(acknowledge) = acknowledgement {
                    acknowledge();
                }
            }
        }
        Ok(())
    }
    pub(super) fn observe_publication(&self, destination: &str, envelope: &Envelope, ok: bool) {
        if let Some(tap) = self.0.endpoint_taps.get(destination) {
            EndpointObservation::new(destination, envelope, ObservedOperation::Publish)
                .record(tap, ok);
        }
    }

    /// Resolves all payload branches once, before transaction staging. Any
    /// volatile destination or failed projection rejects the whole returned unit.
    pub fn intents<M: WireMessage>(
        &self,
        message: &M,
        context: &MessageContext,
        required: bool,
    ) -> Result<Vec<Outgoing>, BusError> {
        self.intents_with_options(message, context, required, &DeliveryOptions::default())
    }

    /// Resolves returned effects with per-publication outgoing metadata.
    pub fn intents_with_options<M: WireMessage>(
        &self,
        message: &M,
        context: &MessageContext,
        required: bool,
        options: &DeliveryOptions,
    ) -> Result<Vec<Outgoing>, BusError> {
        self.0.require_managed_durability()?;
        let envelope = context.outgoing(Envelope::encode(message)?, &self.0.propagated)?;
        self.envelope_intents_with_options(envelope, context, required, options)
    }

    pub(crate) fn returned_remote_intent<M: WireMessage>(
        &self,
        destination: &raddle::routing::EndpointAlias,
        message: &M,
        context: &MessageContext,
    ) -> Result<Outgoing, BusError> {
        self.0.require_managed_durability()?;
        let endpoint = destination.as_str();
        match self.0.endpoints.get(endpoint) {
            Some(Endpoint::Remote(_)) => {}
            Some(_) => {
                return Err(BusError::Invalid(
                    "returned destination must be a remote alias",
                ));
            }
            None => return Err(BusError::NoRoute),
        }
        let envelope = context.outgoing(Envelope::encode(message)?, &self.0.propagated)?;
        let route = Route::direct(endpoint.to_owned(), key::<M>()?, "direct");
        let mut intents = self.prepare_intents(&envelope, context, &[route], true)?;
        intents.pop().ok_or(BusError::NoRoute)
    }

    /// Resolves returned branches for enrolled local PostgreSQL subscriptions.
    /// The effect refuses a different store at execution; it never publishes
    /// before the parent commits.
    pub fn grouped_intents<M: WireMessage>(
        &self,
        message: &M,
        context: &MessageContext,
        mut options: raddle::grouping::DispatchOptions,
        required: bool,
    ) -> Result<Vec<PreparedOutgoing>, BusError> {
        self.0.require_managed_durability()?;
        let policy = self.0.partition_key_policy;
        if policy == PartitionKeyPolicy::OutgoingGroup {
            context.envelope().require_plaintext()?;
        }
        if policy == PartitionKeyPolicy::ParentGroup && options.partition_key.is_none() {
            options.partition_key = context
                .envelope()
                .dispatch()
                .and_then(|dispatch| dispatch.group())
                .map(|group| group.as_str().to_owned());
        }
        let original = Arc::new(context.outgoing(
            with_options(Envelope::encode(message)?, options)?,
            &self.0.propagated,
        )?);
        let routes = self.0.resolver.routes(&key::<M>()?);
        if required && routes.is_empty() {
            return Err(BusError::NoRoute);
        }
        let mut prepared = BTreeMap::new();
        let mut intents = Vec::with_capacity(routes.len());
        let route_plan = route_plan(routes)?;
        for route in routes {
            let (Some((grouping, contracts)), Endpoint::Durable(store)) = (
                self.0.grouped_durable.get(&route.destination),
                &self.0.endpoints[&route.destination],
            ) else {
                return Err(BusError::NonAtomicRoute);
            };
            let path = route.path_key();
            let envelope = prepared
                .entry(path.clone())
                .or_insert_with(|| {
                    let envelope =
                        route.prepare(&original, context.origin(), &self.0.propagated)?;
                    let resolved =
                        self.0
                            .resolver
                            .prepare_group(&envelope, context.origin(), true)?;
                    policy.promote(resolved, context.envelope().dispatch())
                })
                .clone()?;
            let envelope =
                self.outgoing_headers(&route.destination, envelope, &HeaderChanges::new())?;
            if !contracts.contains(&(envelope.contract().to_owned(), envelope.version())) {
                return Err(BusError::Invalid(
                    "grouped durable target has no matching receiver",
                ));
            }
            let exempt = self.0.resolver.exempt(&envelope);
            let mut delivery =
                Delivery::new(DeliveryKind::Local, &route.destination, context.now());
            delivery.expires_at = self.expires_at(
                &route.destination,
                &(envelope.contract().to_owned(), envelope.version()),
                envelope.created_at(),
                None,
            )?;
            intents.push(PreparedOutgoing {
                store: store.clone(),
                grouping: grouping.clone(),
                delivery,
                original: Arc::clone(&original),
                final_envelope: envelope,
                path,
                route_plan,
                exempt,
            });
        }
        Ok(intents)
    }
    pub(super) fn envelope_intents(
        &self,
        envelope: Envelope,
        context: &MessageContext,
        required: bool,
    ) -> Result<Vec<Outgoing>, BusError> {
        self.envelope_intents_with_options(envelope, context, required, &DeliveryOptions::default())
    }

    fn envelope_intents_with_options(
        &self,
        envelope: Envelope,
        context: &MessageContext,
        required: bool,
        options: &DeliveryOptions,
    ) -> Result<Vec<Outgoing>, BusError> {
        let key = (envelope.contract().to_owned(), envelope.version());
        let routes = self.0.resolver.routes(&key);
        self.prepare_intents_with_options(&envelope, context, routes, required, options)
    }

    pub(super) fn prepare_intents(
        &self,
        envelope: &Envelope,
        context: &MessageContext,
        routes: &[Route],
        required: bool,
    ) -> Result<Vec<Outgoing>, BusError> {
        self.prepare_intents_with_options(
            envelope,
            context,
            routes,
            required,
            context
                .delivery_options
                .as_deref()
                .unwrap_or(&DeliveryOptions::default()),
        )
    }

    fn prepare_intents_with_options(
        &self,
        envelope: &Envelope,
        context: &MessageContext,
        routes: &[Route],
        required: bool,
        options: &DeliveryOptions,
    ) -> Result<Vec<Outgoing>, BusError> {
        self.require_non_actor(envelope)?;
        envelope.require_legacy_dispatch()?;
        context.envelope().require_legacy_dispatch()?;
        if self
            .0
            .resolver
            .grouping_active(&(envelope.contract().to_owned(), envelope.version()))
            || routes.iter().any(|route| {
                self.0.is_partitioned(&route.destination)
                    || self.0.grouped_remotes.contains(&route.destination)
            })
        {
            return Err(BusError::Invalid(
                "native grouping returned intents require future prepared custody",
            ));
        }
        if required && routes.is_empty() {
            return Err(BusError::NoRoute);
        }
        self.preflight_routes(routes, context.origin().tenant())?;
        let mut outputs: Vec<Outgoing> = Vec::new();
        let mut prepared = BTreeMap::new();
        let mut grouped = BTreeMap::new();
        for route in routes {
            let kind = match &self.0.endpoints[&route.destination] {
                Endpoint::Local(_) | Endpoint::Policy(_) => return Err(BusError::NonAtomicRoute),
                Endpoint::Durable(_) => DeliveryKind::Local,
                Endpoint::Remote(transport) if !transport.discards() => DeliveryKind::Remote,
                Endpoint::Remote(_) => return Err(BusError::NonAtomicRoute),
            };
            let path = route.path_key();
            let projected = prepared
                .entry(path.clone())
                .or_insert_with(|| {
                    let output = route.prepare(envelope, context.origin(), &self.0.propagated)?;
                    self.0
                        .resolver
                        .prepare_group(&output, context.origin(), false)
                })
                .clone()?;
            projected.require_legacy_dispatch()?;
            let outgoing =
                self.outgoing_headers(&route.destination, projected, &options.headers)?;
            let output_key = (outgoing.contract().to_owned(), outgoing.version());
            let mut delivery = Delivery::new(kind, &route.destination, context.now());
            delivery.expires_at = self.expires_at(
                &route.destination,
                &output_key,
                outgoing.created_at(),
                options.expiration,
            )?;
            // Project each path once. Share its payload across destinations only
            // when their final outgoing headers also match.
            let index = *grouped
                .entry((path, outgoing.headers().clone()))
                .or_insert_with(|| {
                    let index = outputs.len();
                    outputs.push(Outgoing {
                        envelope: outgoing,
                        deliveries: Vec::new(),
                    });
                    index
                });
            outputs[index].deliveries.push(delivery);
        }
        Ok(outputs)
    }
}

fn apply_header_changes(envelope: Envelope, changes: &HeaderChanges) -> Result<Envelope, BusError> {
    if changes.is_empty() {
        return Ok(envelope);
    }
    let mut headers = envelope.headers().clone();
    for (name, value) in changes {
        if matches!(
            name.as_str(),
            super::response::REQUIRED_RESPONSE | super::response::RESPONSE_TO
        ) {
            return Err(BusError::Invalid("reserved response header"));
        }
        if let Some(value) = value {
            headers.insert(name.clone(), value.clone());
        } else {
            headers.remove(name);
        }
    }
    Ok(envelope.with_headers(headers)?)
}

fn route_plan(routes: &[Route]) -> Result<[u8; 32], raddle::wire::WireError> {
    let inventory: Vec<_> = routes
        .iter()
        .map(|route| (&route.destination, route.path_key()))
        .collect();
    let bytes = serde_json::to_vec(&inventory)?;
    Ok(Sha256::digest(bytes).into())
}

pub(super) fn with_options(
    envelope: Envelope,
    options: raddle::grouping::DispatchOptions,
) -> Result<Envelope, raddle::wire::WireError> {
    if options.group.is_none() && options.partition_key.is_none() {
        return Ok(envelope);
    }
    envelope.with_dispatch(raddle::grouping::Dispatch::explicit(options))
}

/// The local outcome of a broadcast. Queued handlers still run under their
/// endpoint's normal execution policy.
#[derive(Debug)]
#[non_exhaustive]
pub enum LocalBroadcast<E> {
    /// The configured local endpoints accepted the event.
    Admitted,
    /// The typed runtime completed local invocation (possibly with no subscribers).
    Invoked(PublishReport<E>),
}
