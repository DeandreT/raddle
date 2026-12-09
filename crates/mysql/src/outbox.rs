//! Transactional staging and caller-polled same-database queue handoff.

mod queue;
mod transaction;
mod worker;

pub use queue::NativeQueue;
pub use transaction::{BusinessFuture, Scope};
pub use worker::{Outcome, Worker};

use raddle::{SubscriptionName, wire::WireError};

/// Failure to stage, claim, or settle an outgoing envelope.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// Invalid tenant, destination alias, or timing configuration.
    #[error("invalid outbox configuration: {0}")]
    Invalid(&'static str),
    /// Wire validation or persistence encoding failed.
    #[error("invalid outbox envelope")]
    Wire(#[from] WireError),
    /// One staging call failed or was cancelled, so the transaction rolls back.
    #[error("outbox transaction contains an unsuccessful staging operation")]
    StagingFailed,
    /// The exact tenant and destination have not been registered for native delivery.
    #[error("native queue is not provisioned")]
    UnregisteredQueue,
    /// The native queue already holds this identity with different envelope bytes.
    #[error("native queue envelope conflicts with existing custody")]
    QueueConflict,
    /// The locked row was not changed as expected.
    #[error("outbox settlement did not change the claimed row")]
    Settlement,
    /// SQL or commit failed; a commit error can have an uncertain outcome.
    #[error("outbox database operation failed")]
    Database(#[from] sqlx::Error),
}

pub(crate) fn validate_tenant(tenant: &str) -> Result<(), Error> {
    if tenant.len() > 128 || tenant.trim().is_empty() || tenant.chars().any(char::is_control) {
        return Err(Error::Invalid("tenant"));
    }
    Ok(())
}

fn validate_destination(destination: &str) -> Result<(), Error> {
    SubscriptionName::try_new(destination).map_err(|_| Error::Invalid("destination alias"))?;
    Ok(())
}
