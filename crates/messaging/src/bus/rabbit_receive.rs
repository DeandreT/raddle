use std::sync::Arc;
use std::time::Duration;

use futures_util::stream::{FuturesUnordered, StreamExt};
use opentelemetry::trace::{
    FutureExt, SpanContext, SpanId, SpanKind, Status, TraceContextExt, TraceFlags, TraceId,
    TraceState, Tracer,
};
use opentelemetry::{Context, KeyValue, global};
use raddle::transport::{ReceiveEndpointMode, ReceiveSettlement};
use raddle::wire::{Envelope, EnvelopeLimits};
use raddle_host::{Host, HostError, RestartPolicy, ServiceContext, ServiceFailure};
use raddle_rabbitmq::{Connection, Error, HeldMessage, Receiver, Requeue};
use tracing::Instrument;

use super::{BusError, MessageBus, ReceiveAdmission, ReceivingEndpoint};
use crate::attempt_telemetry::trace_parent;
use crate::receive_telemetry::ReceiveTrace;
use crate::{IngressDecoder, ReceiveIdempotency, TrustedOrigin};

/// An ordinary RabbitMQ receiving endpoint with bounded native settlements.
///
/// Register once per endpoint. The connection remains application-owned.
/// Requeues and uncertain settlements stay eligible on the same registration.
pub struct RabbitNativeAck<D, F> {
    target: ReceivingEndpoint,
    origin: TrustedOrigin,
    decoder: D,
    handler_failure: F,
    parallelism: usize,
    trace_receive: bool,
}

impl MessageBus {
    /// Binds RabbitMQ settlement to ordinary inline, buffered, or durable
    /// admission. Acknowledgement follows handler completion, volatile queue
    /// acceptance, or committed durable custody, respectively. A durable inbox
    /// ignores the in-memory option with a warning.
    pub fn rabbit_receive<D, F>(
        &self,
        destination: &str,
        origin: TrustedOrigin,
        decoder: D,
        parallelism: u16,
        idempotency: Option<ReceiveIdempotency>,
        handler_failure: F,
    ) -> Result<RabbitNativeAck<D, F>, BusError>
    where
        D: IngressDecoder,
        F: Fn(&BusError) -> Requeue + Send + Sync,
    {
        if !(1..=256).contains(&parallelism) {
            return Err(BusError::Invalid(
                "invalid native acknowledgement parallelism",
            ));
        }
        Ok(RabbitNativeAck {
            target: self.receiving_endpoint_with_idempotency(
                destination,
                origin.clone(),
                idempotency,
            )?,
            origin,
            decoder,
            handler_failure,
            parallelism: usize::from(parallelism),
            trace_receive: false,
        })
    }
}

impl<D, F> RabbitNativeAck<D, F>
where
    D: IngressDecoder,
    F: Fn(&BusError) -> Requeue + Send + Sync,
{
    /// Enables payload-free receive diagnostics for this registration.
    ///
    /// Reports creation-to-receipt lag, the raw native body byte count at
    /// decode, and receipt-to-start dwell for ordinary local handlers. Dwell
    /// is process-local and is not inferred for later durable attempts.
    ///
    /// Inline execution also starts a consumer span in the configured
    /// OpenTelemetry provider, parented by a valid incoming `traceparent`.
    pub fn trace_receive(mut self, enabled: bool) -> Self {
        self.trace_receive = enabled;
        self
    }

    /// Registers ordinary broker intake under the Host external service lifecycle.
    /// The queue must exist. Only the consumer channel starts with the Host;
    /// the application retains its supplied connection.
    pub fn attach(
        self,
        host: &mut Host,
        name: &str,
        connection: Connection,
        queue: &str,
        prefetch: u16,
    ) -> Result<(), HostError>
    where
        D: 'static,
        F: 'static,
    {
        if queue.is_empty() || queue.len() > 255 || !(1..=256).contains(&prefetch) {
            return Err(HostError::Invalid("invalid RabbitMQ consumer bounds"));
        }
        let queue: Arc<str> = queue.into();
        let registration = Arc::new(self);
        host.external_service(name, RestartPolicy::NEVER, move |context| {
            let (connection, queue, registration) =
                (connection.clone(), queue.clone(), registration.clone());
            async move {
                let mut receiver = connection
                    .receiver(&queue, prefetch)
                    .await
                    .map_err(classify)?;
                let handled = registration.run(&mut receiver, context).await;
                let closed = receiver.close().await;
                handled.and(closed).map_err(classify)
            }
        })
    }

    /// Runs an already open receiver. Cooperative stop drains active deliveries
    /// before returning; the owner must then close the receiver.
    pub async fn run(
        &self,
        receiver: &mut Receiver,
        mut context: ServiceContext,
    ) -> Result<(), Error> {
        let mut active = FuturesUnordered::new();
        context.set_ready(true);
        loop {
            tokio::select! {
                biased;
                () = context.cancelled() => break,
                Some(result) = active.next(), if !active.is_empty() => result?,
                delivery = receiver.receive(Duration::from_secs(1)), if active.len() < self.parallelism => {
                    if let Some(delivery) = delivery? {
                        let trace = self.trace_receive.then(|| ReceiveTrace::rabbitmq(self.target.endpoint()));
                        active.push(self.handle(delivery, trace));
                    }
                }
            }
        }
        context.set_ready(false);
        while let Some(result) = active.next().await {
            result?;
        }
        Ok(())
    }

    async fn handle(
        &self,
        mut delivery: HeldMessage,
        trace: Option<ReceiveTrace>,
    ) -> Result<(), Error> {
        let Ok((body, _)) = delivery.native() else {
            return delivery.reject(Requeue::No).await;
        };
        let decode = self.decoder.decode(body, &self.origin);
        let decoded = match trace.as_ref() {
            Some(trace) => decode.instrument(trace.decode_span(body.len())).await,
            None => decode.await,
        };
        let envelope = match decoded {
            Ok(envelope) if envelope.validate(EnvelopeLimits::default()).is_ok() => envelope,
            // No handler ran. Its retry policy cannot repair failed decoding.
            _ => return delivery.reject(Requeue::No).await,
        };
        if let Some(trace) = &trace {
            trace.record_lag(envelope.created_at());
        }
        let id = envelope.id();
        let consumer = (trace.is_some() && self.target.mode() == ReceiveEndpointMode::Inline)
            .then(|| consumer_context(self.target.endpoint(), &envelope));
        let dispatch = self.target.dispatch_delivery_with(envelope, |context| {
            if let Some(trace) = trace {
                context.with_local_data(trace)
            } else {
                context
            }
        });
        let admission = if let Some(consumer) = consumer {
            let result = dispatch.with_context(consumer.clone()).await;
            consumer.span().set_status(if result.is_ok() {
                Status::Ok
            } else {
                Status::error("inline dispatch failed")
            });
            result
        } else {
            dispatch.await
        };
        match admission {
            Ok(ReceiveAdmission::Duplicate | ReceiveAdmission::DurableAdmitted) => {
                delivery.complete().await
            }
            Ok(ReceiveAdmission::InlineCompleted | ReceiveAdmission::BufferedAdmitted) => {
                delivery.complete().await?;
                self.target
                    .settled(id, ReceiveSettlement::ConfirmedCompletion);
                Ok(())
            }
            Err(error) => {
                let requeue = (self.handler_failure)(&error);
                delivery.reject(requeue).await?;
                if requeue == Requeue::No {
                    self.target
                        .settled(id, ReceiveSettlement::ConfirmedTerminal);
                }
                Ok(())
            }
        }
    }
}

fn consumer_context(endpoint: &str, envelope: &Envelope) -> Context {
    let parent = Context::new();
    let parent = match envelope.headers().get("traceparent").and_then(|header| {
        let (trace, span, flags) = trace_parent(header)?;
        Some(SpanContext::new(
            TraceId::from_hex(trace).ok()?,
            SpanId::from_hex(span).ok()?,
            TraceFlags::new(u8::from_str_radix(flags, 16).ok()?),
            true,
            TraceState::default(),
        ))
    }) {
        Some(remote) => parent.with_remote_span_context(remote),
        None => parent,
    };
    let tracer = global::tracer("raddle.messaging");
    let span = tracer.build_with_context(
        tracer
            .span_builder("raddle.rabbitmq.consume")
            .with_kind(SpanKind::Consumer)
            .with_attributes([
                KeyValue::new("messaging.system", "rabbitmq"),
                KeyValue::new("messaging.destination.name", endpoint.to_owned()),
                KeyValue::new("messaging.message.id", envelope.id().to_string()),
            ]),
        &parent,
    );
    parent.with_span(span)
}

fn classify(error: Error) -> ServiceFailure {
    match error {
        Error::Invalid(_) => ServiceFailure::Permanent,
        _ => ServiceFailure::Transient,
    }
}
