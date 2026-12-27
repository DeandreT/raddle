use std::sync::Arc;

use chrono::{DateTime, Utc};
use raddle::{
    Runtime,
    transport::{Transport, TransportError},
    wire::{Envelope, WireError, WireMessage},
};
use raddle_host::{HostHandle, RuntimeMode};
use raddle_postgres::{RetryPolicy, Store};

use super::{BusBuilder, BusError, BusMode, Endpoint, MessageBus};
use crate::{
    MessageContext, TrustedOrigin,
    effects::Outgoing,
    routing::Route,
    scoped::{self, CommitReceipt, Committed, ConfirmedFlush, Failure, Flush, ScopedHandler},
};

impl BusBuilder {
    /// Builds a request-driven bus using one PostgreSQL store and confirmed
    /// publishers. The host must be configured for `ServerlessWithOutbox`.
    pub fn serverless_with_outbox(
        runtime: Runtime,
        host: &HostHandle,
        store: Store,
        policy: RetryPolicy,
    ) -> Result<Self, BusError> {
        if host.mode() != RuntimeMode::ServerlessWithOutbox {
            return Err(BusError::Invalid("host does not allow a serverless outbox"));
        }
        Ok(Self {
            mode: BusMode::ServerlessWithOutbox { store, policy },
            allow_remote: false,
            ..Self::new(runtime)
        })
    }

    /// Declares a local PostgreSQL subscription without starting a receiver.
    /// Register its handler on the explicit durability pass.
    pub fn serverless_local(&mut self, name: &str) -> Result<(), BusError> {
        let BusMode::ServerlessWithOutbox { store, .. } = &self.mode else {
            return Err(BusError::Invalid("serverless outbox is not configured"));
        };
        self.durable(name, store.clone())
    }
}

impl MessageBus {
    /// Shares the same alias-bound publishers between confirmed inline sends
    /// and explicit recovery. An unconfigured alias remains retryable.
    pub fn outbox_transport(&self) -> OutboxTransport {
        OutboxTransport { bus: self.clone() }
    }

    /// Executes one typed request in the configured store. Commits business
    /// work and delivery intents before attempting the receipt's remote jobs.
    /// Local jobs and any unconfirmed sends are owned by the explicit pass.
    pub async fn execute_serverless<M, H>(
        &self,
        handler: Arc<H>,
        context: MessageContext,
    ) -> Result<Committed<H::Reply>, Failure<H::Error>>
    where
        M: WireMessage,
        H: ScopedHandler<M>,
    {
        let BusMode::ServerlessWithOutbox { store, policy } = &self.0.mode else {
            return Err(Failure::Closed);
        };
        self.require_unpartitioned_execution(context.envelope())
            .map_err(|_| {
                Failure::Wire(WireError::Invalid(
                    "grouped scoped execution is unsupported",
                ))
            })?;
        let deadline =
            tokio::time::Instant::now() + self.deadline::<M>().map_err(|_| Failure::Closed)?;
        let cancellation = context.cancellation().child();
        let context = context
            .with_cancellation(cancellation.clone())
            .with_bus(self.clone());
        let scope = tokio::select! {
            biased;
            () = cancellation.cancelled() => return Err(Failure::Cancelled),
            _ = tokio::time::sleep_until(deadline) => return Err(Failure::TimedOut),
            result = store.begin() => result?,
        };
        let flush = Arc::new(ConfirmedFlush::new(
            store.clone(),
            self.outbox_transport(),
            *policy,
        ));
        scoped::run::<M, H>(handler, scope, context, deadline, flush, |_| ()).await
    }

    /// Books all configured destinations for the explicit pass. Even work
    /// that is already due is booked rather than flushed inside this call.
    pub async fn schedule<M: WireMessage>(
        &self,
        message: &M,
        origin: TrustedOrigin,
        available_at: DateTime<Utc>,
    ) -> Result<CommitReceipt, BusError> {
        let BusMode::ServerlessWithOutbox { store, .. } = &self.0.mode else {
            return Err(BusError::Invalid("serverless outbox is not configured"));
        };
        let envelope = Envelope::encode(message)?;
        let context = MessageContext::new(origin, envelope.clone(), Utc::now());
        let outputs = self.envelope_intents(envelope, &context, true)?;
        Self::stage_serverless(store, context.origin(), outputs, Some(available_at)).await
    }

    pub(super) async fn dispatch_serverless(
        &self,
        context: &MessageContext,
        routes: &[Route],
        store: &Store,
        policy: RetryPolicy,
    ) -> Result<(), BusError> {
        if routes.is_empty() {
            return Ok(());
        }
        let outputs = self.prepare_intents(context.envelope(), context, routes, false)?;
        let receipt = Self::stage_serverless(store, context.origin(), outputs, None).await?;
        ConfirmedFlush::new(store.clone(), self.outbox_transport(), policy)
            .flush(&receipt)
            .await
            .map_err(|_| BusError::OutboxPending)
    }

    async fn stage_serverless(
        store: &Store,
        origin: &TrustedOrigin,
        outputs: Vec<Outgoing>,
        available_at: Option<DateTime<Utc>>,
    ) -> Result<CommitReceipt, BusError> {
        let mut scope = store.begin().await?;
        let mut receipt = CommitReceipt {
            tenant: origin.tenant().to_owned(),
            ..CommitReceipt::default()
        };
        for mut output in outputs {
            let jobs = if let Some(available_at) = available_at {
                for delivery in &mut output.deliveries {
                    delivery.available_at = available_at;
                }
                scope
                    .stage(
                        origin.source(),
                        origin.tenant(),
                        &output.envelope,
                        &output.deliveries,
                    )
                    .await?
            } else {
                scope
                    .stage_received(
                        origin.source(),
                        origin.tenant(),
                        &output.envelope,
                        &output.deliveries,
                    )
                    .await?
            };
            receipt.record(jobs, &output.deliveries);
        }
        scope.commit(Utc::now()).await?;
        Ok(receipt)
    }
}

/// Confirmed transport resolved against the frozen bus's configured aliases.
#[derive(Clone)]
pub struct OutboxTransport {
    bus: MessageBus,
}

impl Transport for OutboxTransport {
    async fn publish(&self, destination: &str, envelope: &Envelope) -> Result<(), TransportError> {
        self.publish_scoped(destination, None, envelope).await
    }

    async fn publish_scoped(
        &self,
        destination: &str,
        tenant: Option<&str>,
        envelope: &Envelope,
    ) -> Result<(), TransportError> {
        let Some(Endpoint::Remote(transport)) = self.bus.0.endpoints.get(destination) else {
            return Err(TransportError::Transient);
        };
        transport
            .publish(destination, tenant, envelope)
            .await
            .map_err(|error| match error {
                BusError::Transport(error) => error,
                _ => TransportError::Transient,
            })
    }
}
