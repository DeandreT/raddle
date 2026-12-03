use std::collections::BTreeMap;
use std::sync::Arc;

use chrono::Utc;
use raddle::wire::{Envelope, WireMessage};
use raddle_postgres::{Delivery, DeliveryKind};

use super::{BusBuilder, BusError, CancelOnDrop, Endpoint, MessageBus, key};
use crate::effects::Outgoing;
use crate::routing::{Resolver, Route, RoutingConfig, RoutingError, RoutingExplanation};
use crate::{Cancellation, LocalQueue, MessageContext, QueueError, QueueMode, TrustedOrigin};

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

/// An application-owned binding to one inline endpoint and a trusted origin.
pub struct InlineIngress {
    bus: MessageBus,
    endpoint: String,
    queue: LocalQueue,
    origin: TrustedOrigin,
}

impl InlineIngress {
    /// Runs the registered handler for this envelope's contract and version.
    ///
    /// Awaits normal inline completion. Cancellation stops waiting for admission
    /// or drops in-flight execution; it does not undo effects already performed.
    /// Dropping this future also stops its inline job and signals its context.
    pub async fn dispatch(
        &self,
        envelope: Envelope,
        cancellation: &Cancellation,
    ) -> Result<(), BusError> {
        let context = MessageContext::new(self.origin.clone(), envelope, Utc::now())
            .with_cancellation(cancellation.child())
            .with_bus(self.bus.clone());
        let mut guard = CancelOnDrop(Some(context.cancellation().clone()));
        let result = tokio::select! {
            biased;
            () = cancellation.cancelled() => Err(QueueError::Cancelled.into()),
            result = self.bus.submit_local(&self.endpoint, &self.queue, context) => result,
        };
        guard.0 = None;
        result
    }
}

impl MessageBus {
    /// Binds ingress to one configured inline endpoint before messages are read.
    ///
    /// Dispatch uses the registered handlers on that endpoint. Publication
    /// routes and envelope headers cannot select the destination or origin.
    pub fn bind_inline_ingress(
        &self,
        endpoint: &str,
        origin: TrustedOrigin,
    ) -> Result<InlineIngress, BusError> {
        let queue = match self.0.endpoints.get(endpoint) {
            Some(Endpoint::Local(queue)) if queue.mode() == QueueMode::Inline => queue,
            _ => {
                return Err(BusError::Invalid(
                    "ingress binding requires an inline endpoint",
                ));
            }
        };
        Ok(InlineIngress {
            bus: self.clone(),
            endpoint: endpoint.to_owned(),
            queue: queue.clone(),
            origin,
        })
    }

    /// Frozen publication plan and exact legacy invocation view. This executes
    /// neither discovery nor conversion callbacks and promises no handler success.
    pub fn explain<M: WireMessage>(&self) -> Result<RoutingExplanation, BusError> {
        Ok(self.0.resolver.explain(&key::<M>()?))
    }
    /// Explicit configured destination, bypassing publication selectors and
    /// projections. Confirmation means this endpoint's normal custody guarantee.
    pub async fn send_to<M: WireMessage>(
        &self,
        endpoint: &str,
        message: &M,
        origin: TrustedOrigin,
    ) -> Result<(), BusError> {
        if !self.0.endpoints.contains_key(endpoint) {
            return Err(BusError::Invalid("unknown endpoint"));
        }
        let context = MessageContext::new(origin, Envelope::encode(message)?, Utc::now());
        let route = Route::direct(endpoint.into(), key::<M>()?, "direct");
        self.dispatch_routes(context, &[route], true).await
    }
    pub(super) async fn dispatch_routes(
        &self,
        context: MessageContext,
        routes: &[Route],
        required: bool,
    ) -> Result<(), BusError> {
        if required && routes.is_empty() {
            return Err(BusError::NoRoute);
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
                    self.admit(&route.destination, context.clone().with_envelope(envelope))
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
    async fn admit(&self, destination: &str, context: MessageContext) -> Result<(), BusError> {
        match &self.0.endpoints[destination] {
            Endpoint::Policy(queue) => {
                queue
                    .submit(context.with_cancellation(Cancellation::new()))
                    .await?
            }
            Endpoint::Local(queue) => {
                self.submit_local(
                    destination,
                    queue,
                    context.with_cancellation(Cancellation::new()),
                )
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

    async fn submit_local(
        &self,
        destination: &str,
        queue: &LocalQueue,
        context: MessageContext,
    ) -> Result<(), BusError> {
        let key = (
            context.envelope().contract().to_owned(),
            context.envelope().version(),
        );
        let handler_key = (destination.to_owned(), key);
        let handler = Arc::clone(
            self.0
                .handlers
                .get(&handler_key)
                .ok_or(BusError::Invalid("local route has no handler"))?,
        );
        let timeout = self
            .0
            .endpoint_timeouts
            .get(&handler_key)
            .or_else(|| self.0.timeouts.get(&handler_key.1))
            .copied()
            .unwrap_or(self.0.timeout);
        let deadline = tokio::time::Instant::now() + timeout;
        queue
            .submit(async move { handler(context, deadline).await })
            .await?;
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
