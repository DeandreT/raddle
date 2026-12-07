use std::any::{self, TypeId};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;

use tokio::sync::Semaphore;

#[cfg(feature = "execution-metrics")]
use crate::execution_metrics::ExecutionMetrics;
use crate::handler::{ErasedRequest, Subscriber, TypedEvent, TypedRequest};
use crate::handler_policy::{HandlerPolicies, HandlerPolicy, PolicyFamily, PolicyScope};
use crate::pipeline::Pipeline;
use crate::{
    ConfigurationError, Event, EventDelivery, EventFamily, ExecutionContext,
    FamilyRegistrationError, RegistrationError, Request, RequestFamily, Runtime, SubscriptionName,
};

/// Explicit registrations and the shared maximum number of active handlers.
///
/// Defaults to 64 active handlers. Each request and each individual event
/// subscriber uses one permit. A failed registration changes nothing.
pub struct RuntimeBuilder {
    requests: HashMap<TypeId, Box<dyn ErasedRequest>>,
    events: HashMap<TypeId, Vec<Subscriber>>,
    subscriptions: HashSet<SubscriptionName>,
    policies: HandlerPolicies,
    concurrency: usize,
    #[cfg(feature = "execution-metrics")]
    execution_metrics: Option<ExecutionMetrics>,
}

impl RuntimeBuilder {
    /// Creates an empty registry with an explicit concurrency bound.
    ///
    /// Rejects zero or limits larger than Tokio's supported semaphore capacity.
    pub fn try_new(concurrency: usize) -> Result<Self, ConfigurationError> {
        if concurrency == 0 || concurrency > Semaphore::MAX_PERMITS {
            return Err(ConfigurationError::InvalidConcurrency {
                requested: concurrency,
                maximum: Semaphore::MAX_PERMITS,
            });
        }
        Ok(Self {
            requests: HashMap::new(),
            events: HashMap::new(),
            subscriptions: HashSet::new(),
            policies: HandlerPolicies::default(),
            concurrency,
            #[cfg(feature = "execution-metrics")]
            execution_metrics: None,
        })
    }

    /// Records completed local request invocations to an application-owned meter.
    ///
    /// Supply a stable application name as `source`. Each admitted invocation
    /// that returns a result records a duration; a handler error also counts
    /// once with its Rust error type. Dropped futures and admission failures
    /// produce no measurements.
    #[cfg(feature = "execution-metrics")]
    pub fn with_execution_metrics(
        mut self,
        meter: &opentelemetry::metrics::Meter,
        source: impl Into<String>,
    ) -> Self {
        self.execution_metrics = Some(ExecutionMetrics::new(meter, source.into()));
        self
    }

    /// Registers an ordinary async function or reusable closure for a request.
    ///
    /// Captured state must be safe for concurrent calls. Requests need not be
    /// `Clone` or `Sync`. Duplicate request registrations are rejected.
    ///
    /// Handlers must be reusable, not closures that consume captured state:
    ///
    /// ```compile_fail
    /// use std::convert::Infallible;
    /// use raddle::{Request, RuntimeBuilder};
    /// struct Read;
    /// impl Request for Read {
    ///     type Reply = String;
    ///     type Error = Infallible;
    /// }
    /// let value = String::from("consumed");
    /// let mut builder = RuntimeBuilder::default();
    /// builder.handle(move |_: Read| async move { Ok(value) }).unwrap();
    /// ```
    ///
    /// Captured borrows cannot outlive their owner:
    ///
    /// ```compile_fail
    /// use std::convert::Infallible;
    /// use raddle::{Request, RuntimeBuilder};
    /// struct Read;
    /// impl Request for Read {
    ///     type Reply = usize;
    ///     type Error = Infallible;
    /// }
    /// let mut builder = RuntimeBuilder::default();
    /// {
    ///     let value = String::from("borrowed");
    ///     builder.handle(|_: Read| async { Ok(value.len()) }).unwrap();
    /// }
    /// let _runtime = builder.build();
    /// ```
    pub fn handle<M, F, Fut>(&mut self, handler: F) -> Result<&mut Self, RegistrationError>
    where
        M: Request,
        F: Fn(M) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<M::Reply, M::Error>> + Send + 'static,
    {
        self.handle_with_context(move |message, _context| handler(message))
    }

    /// Registers a handler that receives explicit local execution context.
    pub fn handle_with_context<M, F, Fut>(
        &mut self,
        handler: F,
    ) -> Result<&mut Self, RegistrationError>
    where
        M: Request,
        F: Fn(M, ExecutionContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<M::Reply, M::Error>> + Send + 'static,
    {
        let message = TypeId::of::<M>();
        if self.requests.contains_key(&message) {
            return Err(RegistrationError::DuplicateRequest {
                message: any::type_name::<M>(),
            });
        }
        self.requests.insert(
            message,
            Box::new(TypedRequest::<M, F> {
                function: handler,
                marker: PhantomData,
            }),
        );
        Ok(self)
    }

    /// Registers a system request that bypasses application policies.
    /// It still uses typed dispatch and the shared admission limit.
    pub fn handle_system<M, F, Fut>(&mut self, handler: F) -> Result<&mut Self, RegistrationError>
    where
        M: Request,
        F: Fn(M) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<M::Reply, M::Error>> + Send + 'static,
    {
        self.handle(handler)?;
        self.policies.system_requests.insert(TypeId::of::<M>());
        Ok(self)
    }

    /// Adds a policy around every application handler.
    pub fn global_policy(
        &mut self,
        name: SubscriptionName,
        policy: impl HandlerPolicy + 'static,
    ) -> Result<&mut Self, RegistrationError> {
        self.policies.register(name, PolicyScope::Global, policy)?;
        Ok(self)
    }

    /// Adds a policy around the declared application message family.
    pub fn family_policy(
        &mut self,
        name: SubscriptionName,
        family: PolicyFamily,
        policy: impl HandlerPolicy + 'static,
    ) -> Result<&mut Self, RegistrationError> {
        self.policies
            .register(name, PolicyScope::Family(family), policy)?;
        Ok(self)
    }

    /// Adds a policy to this exact application request handler.
    pub fn request_policy<M: Request>(
        &mut self,
        name: SubscriptionName,
        policy: impl HandlerPolicy + 'static,
    ) -> Result<&mut Self, RegistrationError> {
        self.policies
            .register(name, PolicyScope::Request(TypeId::of::<M>()), policy)?;
        Ok(self)
    }

    /// Adds a policy to one named application event subscriber.
    pub fn subscriber_policy(
        &mut self,
        name: SubscriptionName,
        subscriber: SubscriptionName,
        policy: impl HandlerPolicy + 'static,
    ) -> Result<&mut Self, RegistrationError> {
        self.policies
            .register(name, PolicyScope::Subscriber(subscriber), policy)?;
        Ok(self)
    }

    /// Registers an independent event subscriber with a runtime-wide unique name.
    ///
    /// Registration order determines report order, not execution order. Handlers
    /// receive shared immutable deliveries and need not clone payloads.
    pub fn subscribe<E, F, Fut>(
        &mut self,
        name: SubscriptionName,
        handler: F,
    ) -> Result<&mut Self, RegistrationError>
    where
        E: Event,
        F: Fn(EventDelivery<E>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), E::Error>> + Send + 'static,
    {
        self.subscribe_with_context(name, move |delivery, _context| handler(delivery))
    }

    /// Registers an event subscriber that receives explicit execution context.
    pub fn subscribe_with_context<E, F, Fut>(
        &mut self,
        name: SubscriptionName,
        handler: F,
    ) -> Result<&mut Self, RegistrationError>
    where
        E: Event,
        F: Fn(EventDelivery<E>, ExecutionContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), E::Error>> + Send + 'static,
    {
        if self.subscriptions.contains(&name) {
            return Err(RegistrationError::DuplicateSubscription { name });
        }
        self.subscriptions.insert(name.clone());
        self.events
            .entry(TypeId::of::<E>())
            .or_default()
            .push(Subscriber {
                name,
                handler: Box::new(TypedEvent::<E, F> {
                    function: handler,
                    marker: PhantomData,
                }),
            });
        Ok(self)
    }

    /// Registers a system subscriber outside the application policy chain.
    pub fn subscribe_system<E, F, Fut>(
        &mut self,
        name: SubscriptionName,
        handler: F,
    ) -> Result<&mut Self, RegistrationError>
    where
        E: Event,
        F: Fn(EventDelivery<E>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), E::Error>> + Send + 'static,
    {
        self.subscribe(name.clone(), handler)?;
        self.policies.system_subscribers.insert(name);
        Ok(self)
    }

    /// Atomically installs all concrete handlers in a declared request family.
    ///
    /// An empty family or any conflict with an ordinary or family registration
    /// rejects the whole group, leaving this builder unchanged. The consumed
    /// declaration is dropped on failure. Each installed member uses ordinary
    /// exact-type dispatch, typed results, admission and caller-owned cancellation.
    pub fn handle_family<T, R, E, F>(
        &mut self,
        family: RequestFamily<T, R, E, F>,
    ) -> Result<&mut Self, FamilyRegistrationError> {
        if family.members.is_empty() {
            return Err(FamilyRegistrationError::Empty);
        }
        for member in &family.members {
            if self.requests.contains_key(&member.message) {
                return Err(RegistrationError::DuplicateRequest {
                    message: member.diagnostic,
                }
                .into());
            }
        }
        self.requests.extend(
            family
                .members
                .into_iter()
                .map(|member| (member.message, member.handler)),
        );
        Ok(self)
    }

    /// Atomically installs a family's independent named event subscribers.
    ///
    /// Names remain runtime-wide unique. An empty family or any existing name
    /// rejects the entire group; no earlier member is partially installed.
    /// Every concrete subscription retains ordinary fan-out failure isolation,
    /// admission, context and report ordering. No tasks are spawned.
    pub fn subscribe_family<T, E, F>(
        &mut self,
        family: EventFamily<T, E, F>,
    ) -> Result<&mut Self, FamilyRegistrationError> {
        if family.members.is_empty() {
            return Err(FamilyRegistrationError::Empty);
        }
        for (_, subscriber) in &family.members {
            if self.subscriptions.contains(&subscriber.name) {
                return Err(RegistrationError::DuplicateSubscription {
                    name: subscriber.name.clone(),
                }
                .into());
            }
        }
        for (message, subscriber) in family.members {
            self.subscriptions.insert(subscriber.name.clone());
            self.events.entry(message).or_default().push(subscriber);
        }
        Ok(self)
    }

    /// Registers a typed request pipeline under the shared admission limit.
    pub fn handle_pipeline<M: Request>(
        &mut self,
        pipeline: Pipeline<M, M::Reply, M::Error>,
    ) -> Result<&mut Self, RegistrationError> {
        let pipeline = Arc::new(pipeline);
        self.handle_with_context(move |message, context| {
            let pipeline = Arc::clone(&pipeline);
            async move { pipeline.execute(message, context).await }
        })
    }

    /// Registers an independent event pipeline under the shared admission limit.
    pub fn subscribe_pipeline<E: Event>(
        &mut self,
        name: SubscriptionName,
        pipeline: Pipeline<EventDelivery<E>, (), E::Error>,
    ) -> Result<&mut Self, RegistrationError> {
        let pipeline = Arc::new(pipeline);
        self.subscribe_with_context(name, move |delivery, context| {
            let pipeline = Arc::clone(&pipeline);
            async move { pipeline.execute(delivery, context).await }
        })
    }

    /// Freezes the registry. Runtime clones share admission and registrations.
    pub fn build(self) -> Runtime {
        Runtime::new(
            self.requests,
            self.events,
            self.policies.freeze(),
            self.concurrency,
            #[cfg(feature = "execution-metrics")]
            self.execution_metrics,
        )
    }
}

impl Default for RuntimeBuilder {
    fn default() -> Self {
        Self {
            requests: HashMap::new(),
            events: HashMap::new(),
            subscriptions: HashSet::new(),
            policies: HandlerPolicies::default(),
            concurrency: 64,
            #[cfg(feature = "execution-metrics")]
            execution_metrics: None,
        }
    }
}
