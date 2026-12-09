use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use raddle::wire::Envelope;
use raddle_host::{Host, HostError, RestartPolicy, ServiceContext, ServiceFailure};
use tokio::time::timeout;

use crate::connection::validate_entity;
use crate::receiver::valid_session_id;
use crate::{Connection, Error, Receiver, Source};

/// One application-configured session on an externally configured subscription.
#[derive(Clone, Debug)]
pub struct PinnedSubscription {
    /// Existing topic.
    pub topic: String,
    /// Existing session-required subscription.
    pub subscription: String,
    /// Fixed broker session ID, never taken from the envelope.
    pub session_id: String,
    /// Deadline per attach, settlement, or link close. Allow for in-flight
    /// handler work and settlement/close when configuring the host grace period.
    pub operation_timeout: Duration,
}

impl PinnedSubscription {
    /// Registers an external host service. Each attempt acquires a fresh named
    /// receiver and reports ready only after the requested grant. Use a
    /// separate registration for each session that should run concurrently.
    /// Suppressed hosts skip the receiver entirely; the connection stays caller-owned.
    ///
    /// Bind the endpoint and trusted origin in `dispatch`. Return success only
    /// after inline handling or durable admission. On dispatch failure the
    /// delivery is left unsettled. Shutdown stops intake and lets a started
    /// dispatch and settlement finish within the host grace period. The host
    /// awaits link retirement on cooperative shutdown. This listener uses the
    /// original leases; it does not renew the session or message.
    pub fn attach<H, F>(
        self,
        host: &mut Host,
        name: &str,
        policy: RestartPolicy,
        connection: Connection,
        dispatch: H,
    ) -> Result<(), HostError>
    where
        H: Fn(Envelope) -> F + Send + Sync + 'static,
        F: Future<Output = Result<(), ServiceFailure>> + Send + 'static,
    {
        if validate_entity(&self.topic).is_err()
            || validate_entity(&self.subscription).is_err()
            || !valid_session_id(&self.session_id)
            || self.operation_timeout.is_zero()
            || self.operation_timeout > Duration::from_secs(60)
        {
            return Err(HostError::Invalid(
                "invalid pinned Service Bus subscription",
            ));
        }
        let service = Arc::new(self);
        let dispatch = Arc::new(dispatch);
        host.external_service(name, policy, move |context| {
            let (service, dispatch, connection) =
                (service.clone(), dispatch.clone(), connection.clone());
            async move { service.run(context, &connection, &*dispatch).await }
        })
    }

    async fn run<H, F>(
        &self,
        mut context: ServiceContext,
        connection: &Connection,
        dispatch: &H,
    ) -> Result<(), ServiceFailure>
    where
        H: Fn(Envelope) -> F,
        F: Future<Output = Result<(), ServiceFailure>>,
    {
        let source = Source::Subscription {
            topic: self.topic.clone(),
            subscription: self.subscription.clone(),
        };
        let mut receiver = tokio::select! {
            biased;
            () = context.cancelled() => return Ok(()),
            result = timeout(self.operation_timeout, connection.receiver(source, Some(self.session_id.as_str()), 0)) => {
                result.map_err(|_| ServiceFailure::Transient)?.map_err(transport_failure)?
            }
        };

        let processed = if receiver.session_id() == Some(self.session_id.as_str()) {
            context.set_ready(true);
            tracing::event!(
                name: "pinned_session_granted",
                tracing::Level::DEBUG,
                session_id = self.session_id.as_str()
            );
            self.process(&mut context, &mut receiver, dispatch).await
        } else {
            Err(ServiceFailure::Permanent)
        };
        context.set_ready(false);
        let closed = match timeout(self.operation_timeout, receiver.close()).await {
            Ok(Ok(())) => Ok(()),
            _ => Err(ServiceFailure::Transient),
        };
        processed.and(closed)
    }

    async fn process<H, F>(
        &self,
        context: &mut ServiceContext,
        receiver: &mut Receiver,
        dispatch: &H,
    ) -> Result<(), ServiceFailure>
    where
        H: Fn(Envelope) -> F,
        F: Future<Output = Result<(), ServiceFailure>>,
    {
        loop {
            let mut messages = tokio::select! {
                biased;
                () = context.cancelled() => return Ok(()),
                result = receiver.receive(1, Duration::from_secs(1)) => result.map_err(transport_failure)?,
            };
            let Some(message) = messages.first_mut() else {
                continue;
            };
            let envelope = message.decode().map_err(|_| ServiceFailure::Permanent)?;
            let id = envelope.id();
            dispatch(envelope).await?;
            timeout(self.operation_timeout, receiver.complete(message))
                .await
                .map_err(|_| ServiceFailure::Transient)?
                .map_err(transport_failure)?;
            tracing::event!(
                name: "pinned_delivery_settled",
                tracing::Level::DEBUG,
                session_id = self.session_id.as_str(),
                message_id = %id
            );
        }
    }
}

fn transport_failure(error: Error) -> ServiceFailure {
    match error {
        Error::Invalid(_) | Error::Closed => ServiceFailure::Permanent,
        Error::Service => ServiceFailure::Transient,
    }
}
