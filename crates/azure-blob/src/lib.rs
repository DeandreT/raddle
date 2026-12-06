//! Bounded Azure Blob custody and typed, tenant-scoped collections.

mod client;
mod collections;

pub use client::{Blob, Condition, Container, Credentials, Revision};
pub use collections::{Documents, Saga, Sagas};

/// Redacted Azure Blob operation outcome.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// An account, scope, credential or operation argument was invalid.
    #[error("invalid Azure Blob configuration or identity")]
    Invalid,
    /// The explicitly selected container has not been provisioned.
    #[error("Azure Blob container is missing")]
    ContainerMissing,
    /// The blob exists or no longer has the required ETag.
    #[error("Azure Blob conditional operation conflicted")]
    Conflict,
    /// Data or metadata did not fit the negotiated content bounds.
    #[error("invalid or oversized Azure Blob content")]
    Content,
    /// Azure Blob refused the request.
    #[error("Azure Blob operation rejected")]
    Rejected,
    /// Storage availability or a mutation outcome could not be confirmed.
    #[error("Azure Blob operation outcome uncertain")]
    Uncertain,
}
