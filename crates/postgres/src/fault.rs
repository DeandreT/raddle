use chrono::{DateTime, Utc};
use raddle::wire::{Envelope, WireMessage};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{Claim, Delivery, DeliveryKind, Error, FailureDisposition, Store};

/// Native envelope header identifying a worker-generated terminal fault.
pub const AUTO_PUBLISHED: &str = "fault-auto-published";

/// A redacted notification of a terminal typed handler failure.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct HandlerFault {
    /// Original application message after the registered codecs decode it.
    pub message: serde_json::Value,
    /// Concrete Rust error type. Messages, stacks and causes are omitted.
    pub error_type: String,
    /// Original envelope identity.
    pub original_id: Uuid,
    /// Original wire contract, before any upcasting.
    pub original_contract: String,
    /// Original wire version, before any upcasting.
    pub original_version: u32,
    /// Delivery attempts including the terminal attempt.
    pub attempts: u32,
    /// Time the worker made the terminal decision.
    pub failed_at: DateTime<Utc>,
    /// Persisted tenant, never taken from the original headers.
    pub tenant: String,
    /// Persisted original sender, never taken from the original headers.
    pub source: String,
}

impl WireMessage for HandlerFault {
    const NAME: &'static str = "raddle.handler-fault";
    const VERSION: u32 = 1;
}

/// Typed handler error with an explicit retry or rejection decision.
#[derive(Debug)]
pub struct FaultFailure<E> {
    disposition: FailureDisposition,
    error: E,
}

impl<E> FaultFailure<E> {
    /// Retries until the normal attempt budget is exhausted.
    pub fn retry(error: E) -> Self {
        Self {
            disposition: FailureDisposition::Retry,
            error,
        }
    }

    /// Dead-letters the current delivery without another handler attempt.
    pub fn reject(error: E) -> Self {
        Self {
            disposition: FailureDisposition::Reject,
            error,
        }
    }

    pub(crate) fn parts(self) -> (FailureDisposition, E) {
        (self.disposition, self.error)
    }
}

pub(crate) async fn enqueue(
    store: &Store,
    destination: &str,
    claim: &Claim,
    original: &Envelope,
    error_type: &str,
    message: impl FnOnce() -> Result<serde_json::Value, serde_json::Error>,
    failed_at: DateTime<Utc>,
) -> Result<(), Error> {
    let fault = HandlerFault {
        message: message().map_err(raddle::wire::WireError::from)?,
        error_type: error_type.to_owned(),
        original_id: original.id(),
        original_contract: original.contract().to_owned(),
        original_version: original.version(),
        attempts: claim.attempts as u32,
        failed_at,
        tenant: claim.tenant().to_owned(),
        source: claim.source().to_owned(),
    };
    let outgoing = Envelope::encode(&fault)?
        .correlated(
            original.correlation_id().unwrap_or(original.id()),
            original.id(),
        )?
        .with_header(AUTO_PUBLISHED.into(), "true".into())?;
    let mut scope = store.begin().await?;
    scope
        .stage(
            "raddle-handler-fault",
            claim.tenant(),
            &outgoing,
            &[Delivery::new(DeliveryKind::Remote, destination, failed_at)],
        )
        .await?;
    scope.commit(Utc::now()).await
}
