use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use azure_core::date::OffsetDateTime;
use raddle::wire::Envelope;
use raddle_host::{Host, HostError, RestartPolicy, ServiceContext, ServiceFailure};
use tokio::time::{Instant, sleep_until, timeout, timeout_at};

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
        self.attach_with_session_renewal(host, name, policy, connection, Duration::ZERO, dispatch)
    }

    /// Registers the same listener with automatic renewal of its session grant.
    ///
    /// `maximum_renewal_duration` bounds renewal from the time the grant is
    /// acquired, including idle time. Zero disables renewal. Set it longer than
    /// the broker lease to cover handlers that outlive the original grant.
    /// Each renewal also observes `operation_timeout`; a failed renewal fails
    /// the service attempt without completing an in-flight delivery.
    pub fn attach_with_session_renewal<H, F>(
        self,
        host: &mut Host,
        name: &str,
        policy: RestartPolicy,
        connection: Connection,
        maximum_renewal_duration: Duration,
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
            || Instant::now()
                .checked_add(maximum_renewal_duration)
                .is_none()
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
            async move {
                service
                    .run(context, &connection, maximum_renewal_duration, &*dispatch)
                    .await
            }
        })
    }

    async fn run<H, F>(
        &self,
        mut context: ServiceContext,
        connection: &Connection,
        maximum_renewal_duration: Duration,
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
            self.process(
                &mut context,
                &mut receiver,
                maximum_renewal_duration,
                dispatch,
            )
            .await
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
        maximum_renewal_duration: Duration,
        dispatch: &H,
    ) -> Result<(), ServiceFailure>
    where
        H: Fn(Envelope) -> F,
        F: Future<Output = Result<(), ServiceFailure>>,
    {
        let locked_until = receiver
            .session_locked_until()
            .ok_or(ServiceFailure::Permanent)?;
        let mut renewal = if maximum_renewal_duration.is_zero() {
            None
        } else {
            Some(Renewals::new(locked_until, maximum_renewal_duration)?)
        };
        context.set_ready(true);
        tracing::event!(
            name: "pinned_session_granted",
            tracing::Level::DEBUG,
            session_id = self.session_id.as_str(),
            locked_until_unix_ms = unix_millis(locked_until)
        );
        let stop = context.shutdown();
        loop {
            if *stop.borrow() {
                return Ok(());
            }
            let mut wait = Duration::from_secs(1);
            if let Some(renewals) = &mut renewal
                && let Some(next) = renewals.next()
            {
                let remaining = next.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    renewals.renew(receiver, self.operation_timeout).await?;
                    continue;
                }
                wait = wait.min(remaining);
            }
            let mut messages = tokio::select! {
                biased;
                () = context.cancelled() => return Ok(()),
                result = receiver.receive(1, wait) => result.map_err(transport_failure)?,
            };
            let Some(message) = messages.first_mut() else {
                continue;
            };
            let envelope = message.decode().map_err(|_| ServiceFailure::Permanent)?;
            let id = envelope.id();
            let work = dispatch(envelope);
            if let Some(renewals) = &mut renewal {
                renewals
                    .dispatch(receiver, self.operation_timeout, work)
                    .await?;
            } else {
                work.await?;
            }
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

struct Renewals {
    end: Instant,
    due: Instant,
    locked_until: OffsetDateTime,
}

impl Renewals {
    fn new(locked_until: OffsetDateTime, maximum: Duration) -> Result<Self, ServiceFailure> {
        let now = Instant::now();
        Ok(Self {
            end: now.checked_add(maximum).ok_or(ServiceFailure::Permanent)?,
            due: now + renew_delay(locked_until)?,
            locked_until,
        })
    }

    fn next(&self) -> Option<Instant> {
        (self.due < self.end && Instant::now() < self.end).then_some(self.due)
    }

    async fn dispatch(
        &mut self,
        receiver: &mut Receiver,
        operation_timeout: Duration,
        work: impl Future<Output = Result<(), ServiceFailure>>,
    ) -> Result<(), ServiceFailure> {
        let mut work = pin!(work);
        while let Some(next) = self.next() {
            tokio::select! {
                biased;
                result = &mut work => return result,
                () = sleep_until(next) => {}
            }
            let mut renewal = pin!(self.renew(receiver, operation_timeout));
            // Don't drop a request that may have reached the broker just
            // because the handler finished. Resolve it before settlement.
            tokio::select! {
                biased;
                result = &mut work => return result.and(renewal.await),
                result = &mut renewal => result?,
            }
        }
        work.await
    }

    async fn renew(
        &mut self,
        receiver: &mut Receiver,
        operation_timeout: Duration,
    ) -> Result<(), ServiceFailure> {
        let now = Instant::now();
        if now >= self.end {
            return Ok(());
        }
        timeout_at(
            self.end.min(now + operation_timeout),
            receiver.renew_session(),
        )
        .await
        .map_err(|_| ServiceFailure::Transient)?
        .map_err(transport_failure)?;
        let updated = receiver
            .session_locked_until()
            .filter(|until| *until > self.locked_until)
            .ok_or(ServiceFailure::Transient)?;
        self.due = Instant::now() + renew_delay(updated)?;
        self.locked_until = updated;
        tracing::event!(
            name: "pinned_session_renewed",
            tracing::Level::DEBUG,
            session_id = receiver.session_id(),
            locked_until_unix_ms = unix_millis(updated)
        );
        Ok(())
    }
}

fn renew_delay(until: OffsetDateTime) -> Result<Duration, ServiceFailure> {
    let remaining = Duration::try_from(until - OffsetDateTime::now_utc())
        .map_err(|_| ServiceFailure::Transient)?;
    Ok(remaining - (remaining / 2).min(Duration::from_secs(10)))
}

fn unix_millis(until: OffsetDateTime) -> i64 {
    until.unix_timestamp() * 1_000 + i64::from(until.millisecond())
}

fn transport_failure(error: Error) -> ServiceFailure {
    match error {
        Error::Invalid(_) | Error::Closed => ServiceFailure::Permanent,
        Error::Service => ServiceFailure::Transient,
    }
}
