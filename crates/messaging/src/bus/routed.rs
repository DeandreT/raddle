use std::collections::BTreeMap;
use std::sync::Arc;

use chrono::Utc;
use raddle::wire::{Envelope, WireMessage};
use raddle_postgres::{Delivery, DeliveryKind};

use super::{BusBuilder, BusError, Endpoint, MessageBus, key};
use crate::effects::Outgoing;
use crate::routing::{Resolver, Route, RoutingConfig, RoutingError, RoutingExplanation};
use crate::{Cancellation, LocalQueue, MessageContext, QueueError, QueueMode, TrustedOrigin};

/// A trusted ingress bound to one registered receiving endpoint.
#[derive(Clone)]
pub struct ReceivingEndpoint {
    bus: MessageBus,
    destination: String,
    origin: TrustedOrigin,
}

impl ReceivingEndpoint {
    /// Admits an existing envelope through the endpoint's normal handling or
    /// custody path. Admission to a buffered or durable endpoint is not handler
    /// completion. The envelope is preserved and publication routes are bypassed.
    pub async fn dispatch(&self, envelope: Envelope) -> Result<(), BusError> {
        let context = MessageContext::new(self.origin.clone(), envelope, Utc::now())
            .with_bus(self.bus.clone());
        self.bus.admit(&self.destination, context, None).await
    }
}

impl BusBuilder {
    /// Freezes declared layered publication plans and explanations. No I/O or
    /// tasks start here. Legacy route/handler registrations remain explicit pins;
    /// Invoke retains exactly the legacy route view, not publication projections.
    pub fn build_routed(mut self, config: RoutingConfig) -> Result<MessageBus, BusError> {
        let resolver = self.routing_preview(&config)?;
        self.validate_routing(&resolver)?;
        self.resolver = resolver;
        Ok(MessageBus(Arc::new(self)))
    }
    pub(crate) fn routing_preview(&self, config: &RoutingConfig) -> Result<Resolver, BusError> {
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
        )?)
    }
    pub(crate) fn validate_routing(&self, resolver: &Resolver) -> Result<(), BusError> {
        for (key, targets) in &resolver.targets {
            for target in targets {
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
}

impl MessageBus {
    /// Binds an authenticated transport to an existing local, policy or durable
    /// endpoint. A remote publication endpoint is never an ingress destination.
    pub fn receiving_endpoint(
        &self,
        destination: &str,
        origin: TrustedOrigin,
    ) -> Result<ReceivingEndpoint, BusError> {
        self.0.require_messaging()?;
        if !matches!(
            self.0.endpoints.get(destination),
            Some(Endpoint::Local(_) | Endpoint::Policy(_) | Endpoint::Durable(_))
        ) {
            return Err(BusError::Invalid("not a receiving endpoint"));
        }
        Ok(ReceivingEndpoint {
            bus: self.clone(),
            destination: destination.to_owned(),
            origin,
        })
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
        self.0.require_messaging()?;
        if !self.0.endpoints.contains_key(endpoint) {
            return Err(BusError::Invalid("unknown endpoint"));
        }
        let context = MessageContext::new(origin, Envelope::encode(message)?, Utc::now());
        let route = Route::direct(endpoint.into(), key::<M>()?, "direct");
        self.dispatch_routes(context, &[route], true, None).await
    }
    pub(super) async fn dispatch_routes(
        &self,
        context: MessageContext,
        routes: &[Route],
        required: bool,
        buffered_parent: Option<&LocalQueue>,
    ) -> Result<(), BusError> {
        if required && routes.is_empty() {
            return Err(BusError::NoRoute);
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
        let context = context.with_bus(self.clone());
        let mut prepared = BTreeMap::new();
        let mut failure = None;
        for route in routes {
            let result = prepared
                .entry(route.path_key())
                .or_insert_with(|| {
                    route.prepare(context.envelope(), context.origin(), &self.0.propagated)
                })
                .clone();
            let result = match result {
                Ok(envelope) => {
                    self.admit(
                        &route.destination,
                        context.clone().with_envelope(envelope),
                        buffered_parent,
                    )
                    .await
                }
                Err(error) => Err(BusError::Routing(error)),
            };
            if let Err(error) = result
                && failure.is_none()
            {
                failure = Some(error);
            }
        }
        failure.map_or(Ok(()), Err)
    }
    async fn admit(
        &self,
        destination: &str,
        context: MessageContext,
        buffered_parent: Option<&LocalQueue>,
    ) -> Result<(), BusError> {
        let key = (
            context.envelope().contract().to_owned(),
            context.envelope().version(),
        );
        match &self.0.endpoints[destination] {
            Endpoint::Policy(queue) => {
                queue
                    .submit(context.with_cancellation(Cancellation::new()))
                    .await?
            }
            Endpoint::Local(queue) => {
                let handler = Arc::clone(
                    self.0
                        .handlers
                        .get(&(destination.into(), key.clone()))
                        .ok_or(BusError::Invalid("local route has no handler"))?,
                );
                let context = context.with_cancellation(Cancellation::new());
                let timeout = self
                    .0
                    .endpoint_timeouts
                    .get(&(destination.into(), key.clone()))
                    .copied()
                    .or_else(|| self.0.timeouts.get(&key).copied())
                    .unwrap_or(self.0.timeout);
                let deadline = tokio::time::Instant::now() + timeout;
                if queue.mode() == QueueMode::Buffered {
                    let bus = self.clone();
                    let worker = queue.clone();
                    let job = async move {
                        let returned = handler(context.clone(), deadline).await?;
                        context
                            .complete_returns(&bus, returned, None, deadline, Some(&worker))
                            .await
                            .map_err(|error| match error {
                                BusError::Queue(error) => error,
                                _ => QueueError::Handler,
                            })
                    };
                    if buffered_parent.is_some_and(|parent| parent.shares_buffer(queue)) {
                        queue.try_submit_continuation(job)?;
                    } else {
                        queue.submit(job).await?;
                    }
                    return Ok(());
                }
                let required = context.required_response(self)?;
                let returned = queue
                    .submit_inline(handler(context.clone(), deadline))
                    .await?;
                // The inline permit is released before admitting any child.
                context
                    .complete_returns(self, returned, required, deadline, buffered_parent)
                    .await?;
            }
            Endpoint::Durable(store) => {
                let mut scope = store.begin().await?;
                scope
                    .stage_received(
                        context.origin().source(),
                        context.origin().tenant(),
                        context.envelope(),
                        &[Delivery::new(DeliveryKind::Local, destination, Utc::now())],
                    )
                    .await?;
                scope.commit(Utc::now()).await?;
            }
            Endpoint::Remote(transport) => {
                transport.publish(destination, context.envelope()).await?
            }
        }
        Ok(())
    }
    /// Resolves all payload branches once, before transaction staging. Any
    /// volatile destination or failed projection rejects the whole returned unit.
    pub fn intents<M: WireMessage>(
        &self,
        message: &M,
        context: &MessageContext,
        required: bool,
    ) -> Result<Vec<Outgoing>, BusError> {
        self.0.require_messaging()?;
        let envelope = context.outgoing(Envelope::encode(message)?, &self.0.propagated)?;
        self.envelope_intents(envelope, context, required)
    }
    pub(super) fn envelope_intents(
        &self,
        envelope: Envelope,
        context: &MessageContext,
        required: bool,
    ) -> Result<Vec<Outgoing>, BusError> {
        let key = (envelope.contract().to_owned(), envelope.version());
        let routes = self.0.resolver.routes(&key);
        if required && routes.is_empty() {
            return Err(BusError::NoRoute);
        }
        let mut outputs: Vec<Outgoing> = Vec::new();
        let mut prepared = BTreeMap::new();
        for route in routes {
            let kind = match &self.0.endpoints[&route.destination] {
                Endpoint::Local(_) | Endpoint::Policy(_) => return Err(BusError::NonAtomicRoute),
                Endpoint::Durable(_) => DeliveryKind::Local,
                Endpoint::Remote(_) => DeliveryKind::Remote,
            };
            let path = route.path_key();
            let index = if let Some(index) = prepared.get(&path) {
                *index
            } else {
                let output = route.prepare(&envelope, context.origin(), &self.0.propagated)?;
                let index = outputs.len();
                outputs.push(Outgoing {
                    envelope: output,
                    deliveries: Vec::new(),
                });
                prepared.insert(path, index);
                index
            };
            outputs[index]
                .deliveries
                .push(Delivery::new(kind, &route.destination, context.now()));
        }
        Ok(outputs)
    }
}
