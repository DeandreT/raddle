//! Host-owned polling of PostgreSQL event subscriptions.

use std::{sync::Arc, time::Duration};

use raddle::wire::WireError;
use raddle_host::{Host, HostError, RestartPolicy};
use raddle_postgres::{
    Error,
    events::{EventError, EventRelay},
};
use tokio::sync::watch;

mod discovery;
pub use discovery::{DiscoveredRelay, DiscoveryStatus, attach_discovered};

/// Bounded polling and consecutive retry settings for one registered relay.
pub struct Settings {
    /// Delay between completed attempts.
    pub interval: Duration,
    /// Time budget for an entire transactional page.
    pub page_timeout: Duration,
    /// Maximum events per page, including filtered events.
    pub page_size: u32,
    /// Number of additional attempts after consecutive transient failures.
    pub transient_retries: u8,
}

impl Settings {
    fn validate(&self) -> Result<(), HostError> {
        if !(Duration::from_millis(1)..=Duration::from_secs(60)).contains(&self.interval)
            || !(Duration::from_millis(1)..=Duration::from_secs(60)).contains(&self.page_timeout)
            || !(1..=256).contains(&self.page_size)
            || self.transient_retries > 32
        {
            return Err(HostError::Invalid("invalid event relay limits"));
        }
        Ok(())
    }
}

/// Why a relay cannot continue its current page.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum Failure {
    /// A database or timing failure eligible for bounded retry.
    Transient,
    /// The matching event version cannot be decoded by the registered codec.
    UnsupportedEvent,
    /// The event or application mapping is invalid.
    RejectedEvent,
    /// The checkpoint and stream order are inconsistent.
    OrderMismatch,
    /// Misconfiguration or a non-retryable store error.
    Store,
}

/// Observed state of one hosted relay. Committed progress stays in PostgreSQL.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum Status {
    /// Waiting for the first confirmed poll.
    Starting,
    /// Running; the reported stream revision is committed.
    Running(u64),
    /// Waiting for the next bounded retry.
    Retrying,
    /// This relay stopped polling. Other host services can continue.
    Paused(Failure),
    /// Host shutdown joined the relay.
    Stopped,
}

/// Runs a configured relay under ordinary host ownership. Multiple hosts may
/// poll the same checkpoint: PostgreSQL serializes the transactional pages.
///
/// Permanent errors pause only this service. To repair a paused binding,
/// correct the cause and start a fresh registration with the same checkpoint.
/// This observes outbox staging, not dispatch or receiver ordering.
pub fn attach(
    host: &mut Host,
    service_name: &str,
    relay: EventRelay,
    settings: Settings,
) -> Result<watch::Receiver<Status>, HostError> {
    settings.validate()?;
    let Settings {
        interval,
        page_timeout,
        page_size,
        transient_retries,
    } = settings;
    let relay = Arc::new(relay);
    let (status, observe) = watch::channel(Status::Starting);
    host.service(service_name, RestartPolicy::NEVER, move |mut context| {
        let relay = Arc::clone(&relay);
        let status = status.clone();
        async move {
            let mut remaining = transient_retries;
            loop {
                let result = tokio::select! {
                    biased;
                    () = context.cancelled() => break,
                    result = tokio::time::timeout(page_timeout, relay.run_once(page_size)) => result,
                };
                match result {
                    Ok(Ok(progress)) => {
                        remaining = transient_retries;
                        context.set_ready(true);
                        status.send_if_modified(|current| {
                            let next = Status::Running(progress.revision);
                            let changed = *current != next;
                            *current = next;
                            changed
                        });
                    }
                    result => {
                        let reason = match result {
                            Ok(Err(error)) => classify(&error),
                            _ => Failure::Transient,
                        };
                        context.set_ready(false);
                        if reason != Failure::Transient || remaining == 0 {
                            status.send_replace(Status::Paused(reason));
                            context.cancelled().await;
                            break;
                        }
                        remaining -= 1;
                        status.send_replace(Status::Retrying);
                    }
                }
                tokio::select! {
                    biased;
                    () = context.cancelled() => break,
                    () = tokio::time::sleep(interval) => {}
                }
            }
            status.send_replace(Status::Stopped);
            Ok(())
        }
    })?;
    Ok(observe)
}

fn classify(error: &EventError) -> Failure {
    match error {
        EventError::Wire(WireError::Unsupported) | EventError::UnknownContract => {
            Failure::UnsupportedEvent
        }
        EventError::Wire(_) | EventError::Rejected(_) => Failure::RejectedEvent,
        EventError::RevisionGap | EventError::RevisionConflict { .. } => Failure::OrderMismatch,
        EventError::Database(error) | EventError::Transaction(Error::Database(error)) => {
            match error {
                sqlx::Error::Io(_) | sqlx::Error::PoolTimedOut => Failure::Transient,
                sqlx::Error::Database(error)
                    if error.code().is_some_and(|code| {
                        matches!(&*code, "40001" | "40P01" | "55P03" | "57014" | "57P01")
                            || code.starts_with("08")
                    }) =>
                {
                    Failure::Transient
                }
                _ => Failure::Store,
            }
        }
        EventError::Transaction(Error::Capacity) => Failure::Transient,
        _ => Failure::Store,
    }
}
