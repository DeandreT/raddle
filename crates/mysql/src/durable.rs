//! Caller-driven local processing of durable inbox envelopes.

mod dead_letters;
mod native;
mod saga;
mod worker;

pub use dead_letters::{
    ArchiveFilter, DeadLetter, DeadLetterFilter, DeadLetterPage, DeadLetterSummary, Diagnostic,
    DiagnosticText, FailureGroup, NativeDeadLetterPage, ReplayRecord,
};
pub use native::NativeDeliveryState;
pub use saga::{SagaFuture, SagaState, SagaTransition};
pub use worker::{HandlerFailure, HandlerFuture, Outcome, Scope, Worker};

use sqlx::MySqlConnection;

/// An operation whose outcome was not confirmed by the worker.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// An application binding, option or audit field is invalid.
    #[error("invalid durable inbox configuration: {0}")]
    Invalid(&'static str),
    /// SQL failed. The underlying source is private diagnostic data.
    #[error("durable inbox database operation failed")]
    Database(#[from] sqlx::Error),
    /// An outgoing envelope could not be staged in the handler transaction.
    #[error("durable handler outbox staging failed")]
    Outbox(#[from] crate::outbox::Error),
    /// A locked row or its required audit unexpectedly failed to transition.
    #[error("durable inbox state changed unexpectedly")]
    Conflict,
    /// The operation deadline elapsed. An interrupted commit can have succeeded.
    #[error("durable inbox operation timed out")]
    Timeout,
}

// Resolve the immutable, authorized binding before locking a work row, so the
// claim never takes a lock on the source shared by sibling jobs.
async fn source_id(
    connection: &mut MySqlConnection,
    tenant: &str,
    source: &str,
) -> Result<Option<u64>, Error> {
    Ok(sqlx::query_scalar(
        "SELECT source_id FROM raddle_mysql_external_sources WHERE tenant=? AND source_name=?",
    )
    .bind(tenant.as_bytes())
    .bind(source.as_bytes())
    .fetch_optional(connection)
    .await?)
}
