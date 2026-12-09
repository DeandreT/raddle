use std::sync::Arc;
use std::time::Duration;

use futures_util::stream::{FuturesUnordered, StreamExt};
use raddle::transport::ReceiveSettlement;
use raddle::wire::EnvelopeLimits;
use raddle_host::{Host, HostError, RestartPolicy, ServiceContext, ServiceFailure};
use raddle_rabbitmq::{Connection, Error, HeldMessage, Receiver, Requeue};

use super::{BusError, MessageBus, ReceiveAdmission, ReceivingEndpoint};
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
        })
    }
}

impl<D, F> RabbitNativeAck<D, F>
where
    D: IngressDecoder,
    F: Fn(&BusError) -> Requeue + Send + Sync,
{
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
                        active.push(self.handle(delivery));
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

    async fn handle(&self, mut delivery: HeldMessage) -> Result<(), Error> {
        let Ok((body, _)) = delivery.native() else {
            return delivery.reject(Requeue::No).await;
        };
        let envelope = match self.decoder.decode(body, &self.origin).await {
            Ok(envelope) if envelope.validate(EnvelopeLimits::default()).is_ok() => envelope,
            // No handler ran. Its retry policy cannot repair failed decoding.
            _ => return delivery.reject(Requeue::No).await,
        };
        let id = envelope.id();
        match self.target.dispatch_delivery(envelope).await {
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

fn classify(error: Error) -> ServiceFailure {
    match error {
        Error::Invalid(_) => ServiceFailure::Permanent,
        _ => ServiceFailure::Transient,
    }
}
