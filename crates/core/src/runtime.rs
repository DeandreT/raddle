use std::any::{self, TypeId};
use std::collections::HashMap;
use std::sync::Arc;

use futures_util::stream::FuturesUnordered;
use tokio::sync::Semaphore;

#[cfg(feature = "execution-metrics")]
use crate::execution_metrics::ExecutionMetrics;
use crate::handler::{self, ErasedRequest, Subscriber};
use crate::handler_policy::{HandlerInvocation, HandlerPolicies};
use crate::{
    Event, ExecutionContext, ExecutionError, PublishReport, Request, SubscriptionName,
    SubscriptionOutcome,
};

struct Registry {
    requests: HashMap<TypeId, Box<dyn ErasedRequest>>,
    events: HashMap<TypeId, Vec<Subscriber>>,
    policies: HandlerPolicies,
    admission: Semaphore,
    #[cfg(feature = "execution-metrics")]
    execution_metrics: Option<ExecutionMetrics>,
}

/// An immutable registry and bounded local executor.
///
/// Clones share the same registrations and concurrency limit. Calling methods
/// does not spawn tasks: futures are driven by their callers. There is no
/// durable queue, implicit retry, global singleton, or runtime-owned thread.
///
/// A handler must not recursively invoke this runtime while holding its last
/// permit. Call shared business functions directly instead of re-entering it.
#[derive(Clone)]
pub struct Runtime {
    registry: Arc<Registry>,
}

impl Runtime {
    pub(crate) fn new(
        requests: HashMap<TypeId, Box<dyn ErasedRequest>>,
        events: HashMap<TypeId, Vec<Subscriber>>,
        policies: HandlerPolicies,
        concurrency: usize,
        #[cfg(feature = "execution-metrics")] execution_metrics: Option<ExecutionMetrics>,
    ) -> Self {
        Self {
            registry: Arc::new(Registry {
                requests,
                events,
                policies,
                admission: Semaphore::new(concurrency),
                #[cfg(feature = "execution-metrics")]
                execution_metrics,
            }),
        }
    }

    /// Tests registration without acquiring admission or executing user code.
    /// Applications can choose local-first routing without consuming a request.
    pub fn has_request<M: Request>(&self) -> bool {
        self.registry.requests.contains_key(&TypeId::of::<M>())
    }

    /// Checks an exact event type and subscription name without executing it.
    pub fn has_subscriber<E: Event>(&self, name: &SubscriptionName) -> bool {
        self.registry
            .events
            .get(&TypeId::of::<E>())
            .is_some_and(|subscribers| {
                subscribers
                    .iter()
                    .any(|subscriber| &subscriber.name == name)
            })
    }

    /// Executes one local handler, preserving its typed reply and domain error.
    ///
    /// Waits for shared admission. Dropping the future cancels unfinished
    /// execution and releases its permit. Cancellation does not undo side
    /// effects. No execution is started for an unregistered request.
    pub async fn invoke<M: Request>(
        &self,
        message: M,
    ) -> Result<M::Reply, ExecutionError<M::Error>> {
        self.invoke_with_context(message, ExecutionContext::new())
            .await
    }

    /// Executes with explicit local context, preserving normal admission and cancellation.
    ///
    /// Context is diagnostic only. Passing a context does not authorize a request.
    pub async fn invoke_with_context<M: Request>(
        &self,
        message: M,
        context: ExecutionContext,
    ) -> Result<M::Reply, ExecutionError<M::Error>> {
        use tracing::Instrument;

        let handler =
            self.registry
                .requests
                .get(&TypeId::of::<M>())
                .ok_or(ExecutionError::Unregistered {
                    message: any::type_name::<M>(),
                })?;
        let _permit = self
            .registry
            .admission
            .acquire()
            .await
            .map_err(|_| ExecutionError::Closed)?;
        #[cfg(feature = "execution-metrics")]
        let measurement = self
            .registry
            .execution_metrics
            .as_ref()
            .map(|metrics| (metrics, std::time::Instant::now()));
        let span = tracing::debug_span!(
            "raddle.invoke",
            message = any::type_name::<M>(),
            otel.status_code = tracing::field::Empty,
        );
        let result = self
            .registry
            .policies
            .run(
                TypeId::of::<M>(),
                HandlerInvocation {
                    message: any::type_name::<M>(),
                    subscription: None,
                },
                context,
                handler.call(Box::new(message), context),
            )
            .instrument(span.clone())
            .await;
        let result = handler::typed_result(result);
        #[cfg(feature = "execution-metrics")]
        if let Some((metrics, started)) = measurement {
            metrics.record::<M>(
                started.elapsed(),
                matches!(&result, Err(ExecutionError::Handler(_))),
            );
        }
        span.record(
            "otel.status_code",
            if result.is_ok() { "OK" } else { "ERROR" },
        );
        result
    }

    /// Runs independent local subscribers and returns every outcome.
    ///
    /// Subscriber futures share one immutable event allocation, and each waits
    /// for its own admission permit. Outcomes retain registration order, not
    /// completion order. Domain errors do not cancel siblings. A closed runtime
    /// reports `Closed` for subscribers that have not acquired admission.
    ///
    /// An event without subscribers has an empty successful report, even after
    /// admission closes, because no handler needs admission.
    pub async fn publish<E: Event>(&self, event: E) -> PublishReport<E::Error> {
        self.publish_with_context(event, ExecutionContext::new())
            .await
    }

    /// Publishes with explicit diagnostic context; subscriber outcomes remain independent.
    pub async fn publish_with_context<E: Event>(
        &self,
        event: E,
        context: ExecutionContext,
    ) -> PublishReport<E::Error> {
        use futures_util::stream::StreamExt;
        use tracing::Instrument;

        let Some(subscribers) = self.registry.events.get(&TypeId::of::<E>()) else {
            return PublishReport {
                outcomes: Vec::new(),
            };
        };
        let event: Arc<dyn any::Any + Send + Sync> = Arc::new(event);
        let mut pending = FuturesUnordered::new();
        for (index, subscriber) in subscribers.iter().enumerate() {
            let event = Arc::clone(&event);
            pending.push(async move {
                let result = match self.registry.admission.acquire().await {
                    Ok(_permit) => {
                        let result = self
                            .registry
                            .policies
                            .run(
                                TypeId::of::<E>(),
                                HandlerInvocation {
                                    message: any::type_name::<E>(),
                                    subscription: Some(&subscriber.name),
                                },
                                context,
                                subscriber.handler.call(event, context),
                            )
                            .instrument(tracing::debug_span!(
                                "raddle.publish",
                                message = any::type_name::<E>(),
                                subscription = %subscriber.name,
                            ))
                            .await;
                        handler::typed_result(result)
                    }
                    Err(_) => Err(ExecutionError::Closed),
                };
                (
                    index,
                    SubscriptionOutcome {
                        name: subscriber.name.clone(),
                        result,
                    },
                )
            });
        }
        let mut completed = Vec::with_capacity(subscribers.len());
        while let Some(outcome) = pending.next().await {
            completed.push(outcome);
        }
        completed.sort_unstable_by_key(|(index, _)| *index);
        PublishReport {
            outcomes: completed.into_iter().map(|(_, outcome)| outcome).collect(),
        }
    }

    /// Rejects new and waiting handlers across all runtime clones.
    ///
    /// Already admitted handlers are not canceled. Applications should stop
    /// intake, close admission, and join their own in-flight execution tasks.
    pub fn close(&self) {
        self.registry.admission.close();
    }

    /// Whether admission has been permanently closed.
    pub fn is_closed(&self) -> bool {
        self.registry.admission.is_closed()
    }
}
