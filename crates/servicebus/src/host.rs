use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use azure_core::date::OffsetDateTime;
use raddle::wire::Envelope;
use raddle_host::{Host, HostError, RestartPolicy, ServiceContext, ServiceFailure};
use tokio::time::{Instant, sleep, sleep_until, timeout, timeout_at};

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
            || !valid_wait(self.operation_timeout)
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
            SessionHandling {
                operation_timeout: self.operation_timeout,
                maximum_renewal_duration,
                idle_timeout: None,
            }
            .process(&mut context, &mut receiver, dispatch)
            .await
        } else {
            Err(ServiceFailure::Permanent)
        };
        context.set_ready(false);
        processed.and(close(receiver, self.operation_timeout).await)
    }
}

/// One hosted receiver for broker-selected sessions on an existing subscription.
#[derive(Clone, Debug)]
pub struct NextSessionSubscription {
    /// Existing topic.
    pub topic: String,
    /// Existing session-required subscription.
    pub subscription: String,
    /// How long to wait for the next delivery in the current session before
    /// closing its link and accepting another session. Must be in `(0, 60s]`.
    pub session_idle_timeout: Duration,
    /// Deadline per attach, settlement or close. Must be in `(0, 60s]`.
    pub operation_timeout: Duration,
}

impl NextSessionSubscription {
    /// Registers an external host service with one active session and one delivery at a
    /// time. The broker selects every session. An empty accept is retried after
    /// a short delay; other acquisition failures follow the host restart policy.
    /// Suppressed hosts skip the receiver; the connection remains caller-owned.
    ///
    /// Bind `dispatch` to a configured endpoint and trusted origin; session IDs
    /// do not select tenants. Success means inline handling or durable admission
    /// has finished. The service uses the original lease. Shutdown drains
    /// active work within the host grace period and awaits link close.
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
            || !valid_wait(self.session_idle_timeout)
            || !valid_wait(self.operation_timeout)
        {
            return Err(HostError::Invalid(
                "invalid next-session Service Bus subscription",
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
        let handling = SessionHandling {
            operation_timeout: self.operation_timeout,
            maximum_renewal_duration: Duration::ZERO,
            idle_timeout: Some(self.session_idle_timeout),
        };
        let stop = context.shutdown();
        while !*stop.borrow() {
            // Let a bounded accept resolve during shutdown so a late grant
            // can still be closed by the service that acquired it.
            let mut receiver = match timeout(
                self.operation_timeout,
                connection.next_session_receiver(source.clone(), 0),
            )
            .await
            .map_err(|_| ServiceFailure::Transient)?
            {
                Ok(receiver) => receiver,
                Err(Error::NoSessionAvailable) => {
                    tracing::event!(name: "next_session_unavailable", tracing::Level::DEBUG, {});
                    tokio::select! {
                        biased;
                        () = context.cancelled() => return Ok(()),
                        () = sleep(Duration::from_millis(250)) => continue,
                    }
                }
                Err(error) => return Err(transport_failure(error)),
            };
            let session_id = receiver.session_id().map(str::to_owned);
            let processed = handling
                .process(&mut context, &mut receiver, dispatch)
                .await;
            context.set_ready(false);
            processed.and(close(receiver, self.operation_timeout).await)?;
            tracing::event!(
                name: "next_session_released",
                tracing::Level::DEBUG,
                session_id
            );
        }
        Ok(())
    }
}

struct SessionHandling {
    operation_timeout: Duration,
    maximum_renewal_duration: Duration,
    idle_timeout: Option<Duration>,
}

impl SessionHandling {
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
        let stop = context.shutdown();
        if *stop.borrow() {
            return Ok(());
        }
        let session_id = receiver.session_id().ok_or(ServiceFailure::Permanent)?;
        let locked_until = receiver
            .session_locked_until()
            .ok_or(ServiceFailure::Permanent)?;
        let mut renewal = if self.maximum_renewal_duration.is_zero() {
            None
        } else {
            Some(Renewals::new(locked_until, self.maximum_renewal_duration)?)
        };
        context.set_ready(true);
        if self.idle_timeout.is_some() {
            tracing::event!(
                name: "next_session_granted",
                tracing::Level::DEBUG,
                session_id,
                locked_until_unix_ms = unix_millis(locked_until)
            );
        } else {
            tracing::event!(
                name: "pinned_session_granted",
                tracing::Level::DEBUG,
                session_id,
                locked_until_unix_ms = unix_millis(locked_until)
            );
        }
        let mut idle_end = self.idle_timeout.map(|idle| Instant::now() + idle);
        loop {
            if *stop.borrow() {
                return Ok(());
            }
            let mut wait = Duration::from_secs(1);
            if let Some(end) = idle_end {
                let remaining = end.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Ok(());
                }
                wait = wait.min(remaining);
            }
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
            let session_id = receiver.session_id();
            if let Some(idle) = self.idle_timeout {
                idle_end = Some(Instant::now() + idle);
                tracing::event!(
                    name: "next_delivery_settled",
                    tracing::Level::DEBUG,
                    session_id,
                    message_id = %id
                );
            } else {
                tracing::event!(
                    name: "pinned_delivery_settled",
                    tracing::Level::DEBUG,
                    session_id,
                    message_id = %id
                );
            }
        }
    }
}

fn valid_wait(wait: Duration) -> bool {
    !wait.is_zero() && wait <= Duration::from_secs(60)
}

async fn close(receiver: Receiver, deadline: Duration) -> Result<(), ServiceFailure> {
    match timeout(deadline, receiver.close()).await {
        Ok(Ok(())) => Ok(()),
        _ => Err(ServiceFailure::Transient),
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
        Error::Service | Error::NoSessionAvailable => ServiceFailure::Transient,
    }
}
